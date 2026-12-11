//! Milky 事件解析器与 `PlatformAdapter` 实现。

use crate::protocol::{
    IncomingMessage, MessageLocator, MessageScene, MilkyEvent, encode_outgoing_segment, json_i64,
    json_id_string, json_non_empty_str, parse_incoming_segment, plain_text_summary,
};
use async_trait::async_trait;
use nuono_app::platform::normalization::NoticeKind;
use nuono_app::platform::{
    Action, ActionTarget, AdapterCapabilities, MessageType, PlatformAdapter, SenderInfo,
    UnifiedEvent, UnifiedMessage, UnifiedMeta, UnifiedNotice, UnifiedRequest, UnifiedSegment,
};
use nuono_error::{NuonoError, Result};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicI64, Ordering};

/// Milky 协议事件与消息段转换适配器。
pub struct MilkyAdapter {
    self_id: AtomicI64,
}

impl Default for MilkyAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for MilkyAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MilkyAdapter")
            .field("self_id", &self.current_self_id())
            .finish()
    }
}

impl MilkyAdapter {
    #[must_use]
    pub fn new() -> Self {
        Self {
            self_id: AtomicI64::new(0),
        }
    }

    pub fn set_self_id(&self, self_id: i64) {
        if self_id > 0 {
            self.self_id.store(self_id, Ordering::Release);
        }
    }

    #[must_use]
    pub fn current_self_id(&self) -> i64 {
        self.self_id.load(Ordering::Acquire)
    }

    /// 将已反序列化的 Milky 事件转换为 Nuono `UnifiedEvent`。
    ///
    /// 遵循 Milky 向前兼容约定：未知事件类型统一转为 `UnifiedNotice::custom`，不直接报错丢弃。
    ///
    /// # Errors
    /// 当 `message_receive` 载荷缺少必填结构字段时返回平台解析错误。
    pub fn convert_event(&self, event: MilkyEvent) -> Result<UnifiedEvent> {
        let self_id = if event.self_id != 0 {
            self.set_self_id(event.self_id);
            event.self_id
        } else {
            self.current_self_id()
        };
        let self_id_str = (self_id != 0).then(|| self_id.to_string());
        let event_type = event.event_type.as_str();

        match event_type {
            "message_receive" => self.convert_message_receive(self_id, event.time, event.data),
            "group_member_increase" => {
                let group_id = json_id_string(event.data.get("group_id"));
                let user_id = json_id_string(event.data.get("user_id"));
                let operator_id = json_id_string(event.data.get("operator_id"))
                    .or_else(|| json_id_string(event.data.get("invitor_id")));
                let is_self = self_id_str.is_some() && user_id == self_id_str;
                let (kind, target) = if is_self {
                    (NoticeKind::BotJoined, self_id_str)
                } else {
                    (NoticeKind::MemberJoined, user_id)
                };
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Notice(
                    UnifiedNotice::new(self_id, kind, event_type, "", raw)
                        .with_actor(operator_id)
                        .with_target(target)
                        .with_group(group_id)
                        .with_time(event.time),
                ))
            }
            "group_member_decrease" => {
                let group_id = json_id_string(event.data.get("group_id"));
                let user_id = json_id_string(event.data.get("user_id"));
                let operator_id = json_id_string(event.data.get("operator_id"));
                let is_self = self_id_str.is_some() && user_id == self_id_str;
                let (kind, target) = if is_self {
                    (NoticeKind::BotLeft, self_id_str)
                } else {
                    (NoticeKind::MemberLeft, user_id)
                };
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Notice(
                    UnifiedNotice::new(self_id, kind, event_type, "", raw)
                        .with_actor(operator_id)
                        .with_target(target)
                        .with_group(group_id)
                        .with_time(event.time),
                ))
            }
            "group_nudge" => {
                let group_id = json_id_string(event.data.get("group_id"));
                let sender_id = json_id_string(event.data.get("sender_id"));
                let receiver_id = json_id_string(event.data.get("receiver_id"));
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Notice(
                    UnifiedNotice::new(self_id, NoticeKind::Poke, event_type, "", raw)
                        .with_actor(sender_id)
                        .with_target(receiver_id)
                        .with_group(group_id)
                        .with_time(event.time),
                ))
            }
            "friend_nudge" => {
                let peer = json_id_string(event.data.get("user_id"));
                let is_self_send = event
                    .data
                    .get("is_self_send")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let is_self_receive = event
                    .data
                    .get("is_self_receive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let (actor, target) = if is_self_send {
                    (
                        self_id_str.clone(),
                        if is_self_receive { self_id_str } else { peer },
                    )
                } else {
                    (peer, if is_self_receive { self_id_str } else { None })
                };
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Notice(
                    UnifiedNotice::new(self_id, NoticeKind::Poke, event_type, "", raw)
                        .with_actor(actor)
                        .with_target(target)
                        .with_time(event.time),
                ))
            }
            "friend_request" => {
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Request(UnifiedRequest {
                    self_id,
                    request_type: "friend".to_owned(),
                    sub_type: "add".to_owned(),
                    raw,
                }))
            }
            "group_join_request" | "group_invitation" | "group_invited_join_request" => {
                let sub_type = if event_type == "group_invitation" {
                    "invite"
                } else {
                    "add"
                };
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Request(UnifiedRequest {
                    self_id,
                    request_type: "group".to_owned(),
                    sub_type: sub_type.to_owned(),
                    raw,
                }))
            }
            "bot_offline" => {
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Meta(UnifiedMeta {
                    self_id,
                    meta_event_type: "lifecycle".to_owned(),
                    sub_type: "offline".to_owned(),
                    raw,
                }))
            }
            _ => {
                let group_id = json_id_string(event.data.get("group_id")).or_else(|| {
                    (event.data.get("message_scene").and_then(Value::as_str) == Some("group"))
                        .then(|| json_id_string(event.data.get("peer_id")))
                        .flatten()
                });
                let actor_id = json_id_string(event.data.get("operator_id"))
                    .or_else(|| json_id_string(event.data.get("sender_id")))
                    .or_else(|| json_id_string(event.data.get("user_id")));
                let target_id = json_id_string(event.data.get("receiver_id"))
                    .or_else(|| json_id_string(event.data.get("target_id")))
                    .or_else(|| json_id_string(event.data.get("user_id")));
                let raw = enrich_raw(event_type, self_id, event.time, event.data);
                Ok(UnifiedEvent::Notice(
                    UnifiedNotice::custom(self_id, event_type, "", raw)
                        .with_actor(actor_id)
                        .with_target(target_id)
                        .with_group(group_id)
                        .with_time(event.time),
                ))
            }
        }
    }

    fn convert_message_receive(
        &self,
        self_id: i64,
        event_time: i64,
        data: Value,
    ) -> Result<UnifiedEvent> {
        let incoming: IncomingMessage = serde_json::from_value(data.clone()).map_err(|error| {
            NuonoError::Platform(format!("Milky message_receive 载荷解析失败: {error}"))
        })?;
        let locator = MessageLocator::new(
            incoming.message_scene,
            incoming.peer_id,
            incoming.message_seq,
        );
        let message_id = locator.to_string();
        let segments: Vec<UnifiedSegment> = incoming
            .segments
            .iter()
            .filter_map(|seg| parse_incoming_segment(seg, incoming.message_scene, incoming.peer_id))
            .collect();
        let content = plain_text_summary(&segments);
        let time = if incoming.time != 0 {
            incoming.time
        } else {
            event_time
        };
        let (message_type, group_id, sender) = match incoming.message_scene {
            MessageScene::Group => {
                let member = incoming.group_member.as_ref();
                let nickname = member
                    .map(|m| m.nickname.trim())
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                let card = member
                    .and_then(|m| m.card.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                let role = member
                    .and_then(|m| m.role.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|r| r.to_ascii_lowercase());
                (
                    MessageType::Group,
                    Some(incoming.peer_id),
                    SenderInfo {
                        user_id: incoming.sender_id.to_string(),
                        nickname,
                        card,
                        role,
                    },
                )
            }
            MessageScene::Friend | MessageScene::Temp => {
                let nickname = incoming
                    .friend
                    .as_ref()
                    .map(|f| f.nickname.trim())
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                let card = incoming
                    .friend
                    .as_ref()
                    .and_then(|f| f.remark.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                (
                    MessageType::Private,
                    None,
                    SenderInfo {
                        user_id: incoming.sender_id.to_string(),
                        nickname,
                        card,
                        role: None,
                    },
                )
            }
        };

        let mut raw = enrich_raw("message_receive", self_id, time, data);
        if let Value::Object(ref mut map) = raw {
            map.insert("message_id".into(), Value::String(message_id.clone()));
            map.insert(
                "sub_type".into(),
                Value::String(incoming.message_scene.as_str().to_owned()),
            );
            map.insert("user_id".into(), json!(incoming.sender_id));
            if let Some(gid) = group_id {
                map.insert("group_id".into(), json!(gid));
            }
            if let Some(group) = incoming.group.as_ref()
                && !group.group_name.trim().is_empty()
            {
                map.insert("group_name".into(), Value::String(group.group_name.clone()));
            }
        }

        Ok(UnifiedEvent::Message(UnifiedMessage {
            message_id,
            self_id,
            user_id: incoming.sender_id,
            group_id,
            content,
            message_type,
            sub_type: incoming.message_scene.as_str().to_owned(),
            sender,
            time,
            raw,
            segments,
        }))
    }
}

fn enrich_raw(event_type: &str, self_id: i64, time: i64, data: Value) -> Value {
    let mut raw = match data {
        Value::Object(map) => Value::Object(map),
        other => json!({ "payload": other }),
    };
    if let Value::Object(ref mut map) = raw {
        map.entry("event_type")
            .or_insert_with(|| Value::String(event_type.to_owned()));
        if self_id != 0 {
            map.entry("self_id").or_insert_with(|| json!(self_id));
        }
        if time != 0 {
            map.entry("time").or_insert_with(|| json!(time));
        }
    }
    raw
}

#[async_trait]
impl PlatformAdapter for MilkyAdapter {
    fn platform_name(&self) -> &str {
        "Milky"
    }

    fn platform_version(&self) -> &str {
        "1.x"
    }

    fn capabilities(&self) -> AdapterCapabilities {
        AdapterCapabilities {
            markdown: false,
            template_markdown: false,
            buttons: false,
            interactions: false,
            send_message: true,
            delete_message: true,
            send_like: true,
            group_admin: true,
            group_ban: true,
            group_kick: true,
            get_group_list: true,
            get_friend_list: true,
            handle_request: true,
            send_image: true,
            send_voice: true,
            send_video: true,
            custom_action: true,
        }
    }

    fn extract_self_id(&self, raw: &str) -> Option<i64> {
        let current = self.current_self_id();
        if current != 0 {
            return Some(current);
        }
        let value = serde_json::from_str::<Value>(raw).ok()?;
        let id = json_i64(value.get("self_id"))?;
        if id > 0 {
            self.set_self_id(id);
            Some(id)
        } else {
            None
        }
    }

    fn parse_incoming(&self, raw: &str) -> Result<UnifiedEvent> {
        let event: MilkyEvent = serde_json::from_str(raw)
            .map_err(|error| NuonoError::Platform(format!("Milky 事件 JSON 解析失败: {error}")))?;
        self.convert_event(event)
    }

    fn build_action(&self, action: &Action) -> Value {
        match action {
            Action::SendMessage { target, message } => {
                let encoded = self.segments_to_protocol(message);
                match target {
                    ActionTarget::Private { user_id } => json!({
                        "action": "send_private_message",
                        "params": { "user_id": user_id, "message": encoded }
                    }),
                    ActionTarget::Group { group_id } => json!({
                        "action": "send_group_message",
                        "params": { "group_id": group_id, "message": encoded }
                    }),
                    ActionTarget::Channel { channel_id, .. } => json!({
                        "action": "send_group_message",
                        "params": { "group_id": channel_id, "message": encoded }
                    }),
                }
            }
            Action::DeleteMessage { message_id } => {
                if let Some(locator) = MessageLocator::parse(message_id) {
                    match locator.scene {
                        MessageScene::Group => json!({
                            "action": "recall_group_message",
                            "params": { "group_id": locator.peer_id, "message_seq": locator.message_seq }
                        }),
                        MessageScene::Friend | MessageScene::Temp => json!({
                            "action": "recall_private_message",
                            "params": { "user_id": locator.peer_id, "message_seq": locator.message_seq }
                        }),
                    }
                } else {
                    json!({
                        "action": "delete_msg",
                        "params": { "message_id": message_id }
                    })
                }
            }
            Action::SendLike { user_id, times } => json!({
                "action": "send_profile_like",
                "params": { "user_id": user_id, "count": times }
            }),
            Action::SetGroupBan {
                group_id,
                user_id,
                duration,
            } => json!({
                "action": "set_group_member_mute",
                "params": { "group_id": group_id, "user_id": user_id, "duration": duration }
            }),
            Action::SetGroupKick {
                group_id,
                user_id,
                reject_add_request,
            } => json!({
                "action": "kick_group_member",
                "params": {
                    "group_id": group_id,
                    "user_id": user_id,
                    "reject_add_request": reject_add_request
                }
            }),
            Action::SetGroupCard {
                group_id,
                user_id,
                card,
            } => json!({
                "action": "set_group_member_card",
                "params": { "group_id": group_id, "user_id": user_id, "card": card }
            }),
            Action::SetGroupLeave { group_id, .. } => json!({
                "action": "quit_group",
                "params": { "group_id": group_id }
            }),
            Action::GetGroupList => json!({
                "action": "get_group_list",
                "params": { "no_cache": false }
            }),
            Action::GetFriendList => json!({
                "action": "get_friend_list",
                "params": { "no_cache": false }
            }),
            Action::GetGroupMemberInfo { group_id, user_id } => json!({
                "action": "get_group_member_info",
                "params": { "group_id": group_id, "user_id": user_id, "no_cache": false }
            }),
            Action::GetLoginInfo => json!({
                "action": "get_login_info",
                "params": {}
            }),
            Action::SetGroupAdmin {
                group_id,
                user_id,
                enable,
            } => json!({
                "action": "set_group_member_admin",
                "params": { "group_id": group_id, "user_id": user_id, "is_set": enable }
            }),
            Action::HandleRequest {
                request_type,
                flag,
                approve,
                remark,
            } => {
                let mut params = json!({
                    "notification_seq": flag.parse::<i64>().unwrap_or_default(),
                    "flag": flag,
                    "approve": approve,
                });
                if let Some(reason) = remark {
                    params["reason"] = json!(reason);
                }
                let action_name = match (request_type.as_str(), *approve) {
                    ("friend", true) => "accept_friend_request",
                    ("friend", false) => "reject_friend_request",
                    (_, true) => "accept_group_request",
                    (_, false) => "reject_group_request",
                };
                json!({
                    "action": action_name,
                    "params": params
                })
            }
            Action::Custom { action, params } => json!({
                "action": action,
                "params": params
            }),
        }
    }

    fn segments_to_protocol(&self, segments: &[UnifiedSegment]) -> Value {
        Value::Array(
            segments
                .iter()
                .filter_map(encode_outgoing_segment)
                .collect(),
        )
    }
}

/// 从任意 Milky 群/成员对象中提取可读展示字符串（供日志和测试复用）。
#[must_use]
pub fn extract_group_name(data: &Value) -> Option<String> {
    json_non_empty_str(data.get("group_name"))
        .or_else(|| json_non_empty_str(data.get("group").and_then(|g| g.get("group_name"))))
}

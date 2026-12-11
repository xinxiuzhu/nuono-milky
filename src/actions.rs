//! 将 Nuono 运行时 action 映射并执行为 Milky HTTP `/api/:api` 调用。

use crate::client::MilkyClient;
use crate::protocol::{
    IncomingMessage, MessageLocator, MessageScene, encode_runtime_message, json_i64,
    json_non_empty_str, parse_incoming_segment, plain_text_summary,
};
use async_trait::async_trait;
use nuono_app::{
    media::{FileSendRequest, FileSendResponse, FileTarget, NativeFileSendRequest},
    platform::outbound::{compatibility_segments, normalized_send_result},
    transport::RuntimeActionSink,
};
use nuono_error::{NuonoError, Result};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// 持有 Milky HTTP 客户端与在线状态标志，负责执行全部出站运行时 action。
#[derive(Clone)]
pub struct MilkyActionSink {
    client: MilkyClient,
    online: Arc<AtomicBool>,
}

impl std::fmt::Debug for MilkyActionSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MilkyActionSink")
            .field("client", &self.client)
            .field("online", &self.online.load(Ordering::Acquire))
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
    Group,
    Private,
}

impl MilkyActionSink {
    #[must_use]
    pub fn new(client: MilkyClient, online: Arc<AtomicBool>) -> Self {
        Self { client, online }
    }

    fn action_name(action: &Value) -> &str {
        action
            .get("action")
            .or_else(|| action.get("method"))
            .and_then(Value::as_str)
            .unwrap_or("")
    }

    fn params(action: &Value) -> &Value {
        action.get("params").unwrap_or(action)
    }

    fn resolve_target(action_name: &str, params: &Value) -> Result<(TargetKind, i64)> {
        let kind = match action_name {
            "send_group_msg" | "send_group_message" => TargetKind::Group,
            "send_private_msg" | "send_private_message" => TargetKind::Private,
            _ => match params.get("message_type").and_then(Value::as_str) {
                Some("group") => TargetKind::Group,
                Some("private" | "direct" | "friend" | "temp") => TargetKind::Private,
                _ if params.get("group_id").is_some() => TargetKind::Group,
                _ if params.get("user_id").is_some() => TargetKind::Private,
                _ => {
                    return Err(NuonoError::MessageSend(
                        "Milky action 缺少明确的 group_id 或 user_id 发送目标".into(),
                    ));
                }
            },
        };
        match kind {
            TargetKind::Group => {
                let gid = json_i64(params.get("group_id")).ok_or_else(|| {
                    NuonoError::MessageSend("Milky 群消息缺少有效的整数 group_id".into())
                })?;
                Ok((TargetKind::Group, gid))
            }
            TargetKind::Private => {
                let uid = json_i64(params.get("user_id")).ok_or_else(|| {
                    NuonoError::MessageSend("Milky 私聊消息缺少有效的整数 user_id".into())
                })?;
                Ok((TargetKind::Private, uid))
            }
        }
    }

    fn extract_reply_seq(params: &Value) -> Option<i64> {
        params
            .get("reply_to")
            .or_else(|| params.get("message_seq"))
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(MessageLocator::parse_message_seq))
            })
    }

    async fn send_message(&self, action: &Value) -> Result<Value> {
        let name = Self::action_name(action);
        let params = Self::params(action);
        let (kind, peer_id) = Self::resolve_target(name, params)?;
        let raw_msg = params
            .get("message")
            .or_else(|| params.get("content"))
            .or_else(|| params.get("text"))
            .ok_or_else(|| NuonoError::MessageFormat("Milky action 缺少 message 字段".into()))?;

        let mut segments = encode_runtime_message(raw_msg)?;
        let has_reply_segment = segments
            .iter()
            .any(|seg| seg.get("type").and_then(Value::as_str) == Some("reply"));
        if !has_reply_segment && let Some(seq) = Self::extract_reply_seq(params) {
            segments.insert(
                0,
                json!({ "type": "reply", "data": { "message_seq": seq } }),
            );
        }
        if segments.is_empty() {
            return Err(NuonoError::MessageFormat("Milky 消息段不能为空".into()));
        }

        let (scene, raw_resp) = match kind {
            TargetKind::Group => (
                MessageScene::Group,
                self.client.send_group_message(peer_id, segments).await?,
            ),
            TargetKind::Private => (
                MessageScene::Friend,
                self.client.send_private_message(peer_id, segments).await?,
            ),
        };
        let mut enriched = raw_resp.clone();
        if let Some(seq) = json_i64(raw_resp.get("message_seq")) {
            let locator = MessageLocator::new(scene, peer_id, seq).to_string();
            if let Value::Object(ref mut map) = enriched {
                map.insert("message_id".into(), Value::String(locator));
            }
        }
        Ok(normalized_send_result(vec![enriched]))
    }

    async fn recall_message(&self, params: &Value) -> Result<Value> {
        let locator = Self::resolve_locator(params)?;
        match locator.scene {
            MessageScene::Group => {
                self.client
                    .recall_group_message(locator.peer_id, locator.message_seq)
                    .await?;
            }
            MessageScene::Friend | MessageScene::Temp => {
                self.client
                    .recall_private_message(locator.peer_id, locator.message_seq)
                    .await?;
            }
        }
        Ok(json!({
            "message_id": locator.to_string(),
            "message_seq": locator.message_seq,
        }))
    }

    async fn get_message(&self, params: &Value) -> Result<Value> {
        let locator = Self::resolve_locator(params)?;
        let data = self
            .client
            .get_message(locator.scene, locator.peer_id, locator.message_seq)
            .await?;
        let msg_val = data.get("message").unwrap_or(&data);
        if let Ok(incoming) = serde_json::from_value::<IncomingMessage>(msg_val.clone()) {
            let segments: Vec<_> = incoming
                .segments
                .iter()
                .filter_map(|seg| {
                    parse_incoming_segment(seg, incoming.message_scene, incoming.peer_id)
                })
                .collect();
            let raw_message = plain_text_summary(&segments);
            let message_json = compatibility_segments(&segments);
            let mut result = json!({
                "message_id": MessageLocator::new(incoming.message_scene, incoming.peer_id, incoming.message_seq).to_string(),
                "message_seq": incoming.message_seq,
                "message_type": if incoming.message_scene == MessageScene::Group { "group" } else { "private" },
                "user_id": incoming.sender_id.to_string(),
                "time": incoming.time,
                "raw_message": raw_message,
                "message": message_json,
                "raw": data,
            });
            if incoming.message_scene == MessageScene::Group {
                result["group_id"] = json!(incoming.peer_id.to_string());
            }
            return Ok(result);
        }
        Ok(data)
    }

    fn resolve_locator(params: &Value) -> Result<MessageLocator> {
        if let Some(raw_id) = json_non_empty_str(params.get("message_id"))
            && let Some(locator) = MessageLocator::parse(&raw_id)
        {
            return Ok(locator);
        }
        let seq = json_i64(params.get("message_seq"))
            .or_else(|| json_i64(params.get("message_id")))
            .ok_or_else(|| {
                NuonoError::Validation(
                    "Milky 撤回/查消息缺少有效的 message_id 或 message_seq".into(),
                )
            })?;
        if let Some(scene_raw) = json_non_empty_str(params.get("message_scene"))
            && let Some(scene) = MessageScene::parse(&scene_raw)
            && let Some(peer_id) = json_i64(params.get("peer_id"))
        {
            return Ok(MessageLocator::new(scene, peer_id, seq));
        }
        if let Some(group_id) = json_i64(params.get("group_id")) {
            return Ok(MessageLocator::new(MessageScene::Group, group_id, seq));
        }
        if let Some(user_id) = json_i64(params.get("user_id")) {
            return Ok(MessageLocator::new(MessageScene::Friend, user_id, seq));
        }
        Err(NuonoError::Validation(
            "Milky 消息操作需要复合 message_id（scene:peer_id:seq）或显式提供 group_id / user_id"
                .into(),
        ))
    }

    async fn upload_file(&self, request: &FileSendRequest) -> Result<FileSendResponse> {
        request.validate()?;
        let uri = format!("base64://{}", request.base64);
        let raw = match &request.target {
            FileTarget::Group { group_id } => {
                let gid = group_id.trim().parse::<i64>().map_err(|_| {
                    NuonoError::Validation("Milky 群文件发送需要整数 group_id".into())
                })?;
                self.client
                    .upload_group_file(gid, &uri, &request.file_name, None)
                    .await?
            }
            FileTarget::Private { user_id } => {
                let uid = user_id.trim().parse::<i64>().map_err(|_| {
                    NuonoError::Validation("Milky 私聊文件发送需要整数 user_id".into())
                })?;
                self.client
                    .upload_private_file(uid, &uri, &request.file_name)
                    .await?
            }
            FileTarget::Channel { .. } => {
                return Ok(FileSendResponse::Unsupported {});
            }
        };
        let file_id = json_non_empty_str(raw.get("file_id"))
            .unwrap_or_else(|| format!("milky-file:{}", request.file_name));
        Ok(FileSendResponse::Sent {
            message_ids: vec![file_id],
            raw,
        })
    }

    async fn execute(&self, action: Value) -> Result<Value> {
        let name = Self::action_name(&action);
        let params = Self::params(&action);
        match name {
            "send_msg"
            | "send_group_msg"
            | "send_private_msg"
            | "send_group_message"
            | "send_private_message" => self.send_message(&action).await,
            "delete_msg" | "delete_message" | "recall_group_message" | "recall_private_message" => {
                self.recall_message(params).await
            }
            "get_msg" | "get_message" => self.get_message(params).await,
            "get_login_info" => {
                let info = self.client.get_login_info().await?;
                Ok(json!({
                    "user_id": info.uin,
                    "uin": info.uin,
                    "nickname": info.nickname,
                }))
            }
            "get_status" => {
                let connected = self.online.load(Ordering::Acquire);
                Ok(json!({
                    "online": connected,
                    "good": connected,
                }))
            }
            "get_version_info" => Ok(json!({
                "app_name": "nuono-milky",
                "app_version": env!("CARGO_PKG_VERSION"),
                "protocol_version": "Milky 1.x",
            })),
            "get_group_list" => {
                let no_cache = params
                    .get("no_cache")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let data = self.client.get_group_list(no_cache).await?;
                Ok(normalize_group_list(data))
            }
            "get_group_info" => {
                let gid = json_i64(params.get("group_id")).ok_or_else(|| {
                    NuonoError::Validation("get_group_info 缺少整数 group_id".into())
                })?;
                let no_cache = params
                    .get("no_cache")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let data = self.client.get_group_info(gid, no_cache).await?;
                Ok(data.get("group").cloned().unwrap_or(data))
            }
            "get_group_member_list" => {
                let gid = json_i64(params.get("group_id")).ok_or_else(|| {
                    NuonoError::Validation("get_group_member_list 缺少整数 group_id".into())
                })?;
                let no_cache = params
                    .get("no_cache")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let data = self.client.get_group_member_list(gid, no_cache).await?;
                Ok(normalize_member_list(data))
            }
            "get_group_member_info" => {
                let gid = json_i64(params.get("group_id")).ok_or_else(|| {
                    NuonoError::Validation("get_group_member_info 缺少整数 group_id".into())
                })?;
                let uid = json_i64(params.get("user_id")).ok_or_else(|| {
                    NuonoError::Validation("get_group_member_info 缺少整数 user_id".into())
                })?;
                let no_cache = params
                    .get("no_cache")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let data = self
                    .client
                    .get_group_member_info(gid, uid, no_cache)
                    .await?;
                Ok(data.get("member").cloned().unwrap_or(data))
            }
            "get_friend_list" => {
                let no_cache = params
                    .get("no_cache")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let data = self.client.get_friend_list(no_cache).await?;
                Ok(data.get("friends").cloned().unwrap_or(data))
            }
            "set_group_ban" | "set_group_member_mute" => {
                let gid = json_i64(params.get("group_id"))
                    .ok_or_else(|| NuonoError::Validation("禁言缺少整数 group_id".into()))?;
                let uid = json_i64(params.get("user_id"))
                    .ok_or_else(|| NuonoError::Validation("禁言缺少整数 user_id".into()))?;
                let duration = json_i64(params.get("duration")).unwrap_or(600).max(0);
                self.client.set_group_member_mute(gid, uid, duration).await
            }
            "set_group_kick" | "kick_group_member" => {
                let gid = json_i64(params.get("group_id"))
                    .ok_or_else(|| NuonoError::Validation("踢人缺少整数 group_id".into()))?;
                let uid = json_i64(params.get("user_id"))
                    .ok_or_else(|| NuonoError::Validation("踢人缺少整数 user_id".into()))?;
                let reject = params
                    .get("reject_add_request")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                self.client.kick_group_member(gid, uid, reject).await
            }
            "set_group_card" | "set_group_member_card" => {
                let gid = json_i64(params.get("group_id"))
                    .ok_or_else(|| NuonoError::Validation("改名片缺少整数 group_id".into()))?;
                let uid = json_i64(params.get("user_id"))
                    .ok_or_else(|| NuonoError::Validation("改名片缺少整数 user_id".into()))?;
                let card = params
                    .get("card")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.client.set_group_member_card(gid, uid, card).await
            }
            "set_group_admin" | "set_group_member_admin" => {
                let gid = json_i64(params.get("group_id"))
                    .ok_or_else(|| NuonoError::Validation("设管理缺少整数 group_id".into()))?;
                let uid = json_i64(params.get("user_id"))
                    .ok_or_else(|| NuonoError::Validation("设管理缺少整数 user_id".into()))?;
                let is_set = params
                    .get("is_set")
                    .or_else(|| params.get("enable"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                self.client.set_group_member_admin(gid, uid, is_set).await
            }
            "set_group_leave" | "quit_group" => {
                let gid = json_i64(params.get("group_id"))
                    .ok_or_else(|| NuonoError::Validation("退群缺少整数 group_id".into()))?;
                self.client.quit_group(gid).await
            }
            "send_like" | "send_profile_like" => {
                let uid = json_i64(params.get("user_id"))
                    .ok_or_else(|| NuonoError::Validation("点赞缺少整数 user_id".into()))?;
                let count = json_i64(params.get("count").or_else(|| params.get("times")))
                    .and_then(|v| i32::try_from(v).ok())
                    .unwrap_or(1)
                    .clamp(1, 20);
                self.client.send_profile_like(uid, count).await
            }
            "set_group_add_request" => {
                let approve = params
                    .get("approve")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let endpoint = if approve {
                    "accept_group_request"
                } else {
                    "reject_group_request"
                };
                self.client.call_api(endpoint, params.clone()).await
            }
            "set_friend_add_request" => {
                let approve = params
                    .get("approve")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let endpoint = if approve {
                    "accept_friend_request"
                } else {
                    "reject_friend_request"
                };
                self.client.call_api(endpoint, params.clone()).await
            }
            "send_file" => {
                let request: FileSendRequest = serde_json::from_value(params.clone())
                    .map_err(|_| NuonoError::Validation("Milky 文件发送请求格式无效".into()))?;
                let response = self.upload_file(&request).await?;
                serde_json::to_value(response).map_err(NuonoError::from)
            }
            "read_inbound_file" => Ok(json!({ "status": "unsupported" })),
            other => {
                let endpoint = other.strip_prefix("milky_").unwrap_or(other);
                self.client.call_api(endpoint, params.clone()).await
            }
        }
    }
}

fn normalize_group_list(data: Value) -> Value {
    if data.is_array() {
        return data;
    }
    data.get("groups").cloned().unwrap_or_else(|| json!([]))
}

fn normalize_member_list(data: Value) -> Value {
    let raw_list = data
        .as_array()
        .or_else(|| data.get("members").and_then(Value::as_array));
    let Some(items) = raw_list else {
        return json!([]);
    };
    Value::Array(
        items
            .iter()
            .map(|member| {
                let mut obj = member.as_object().cloned().unwrap_or_default();
                if let Some(role) = obj.get("role").and_then(Value::as_str) {
                    obj.insert("role".into(), Value::String(role.to_ascii_lowercase()));
                }
                Value::Object(obj)
            })
            .collect(),
    )
}

#[async_trait]
impl RuntimeActionSink for MilkyActionSink {
    async fn call_native_file(&self, request: NativeFileSendRequest) -> Result<FileSendResponse> {
        let compat = request.compatibility_request()?;
        self.upload_file(&compat).await
    }

    async fn validate_native_target(
        &self,
        target: &nuono_app::platform::normalization::DeliveryTarget,
    ) -> Result<()> {
        use nuono_app::platform::normalization::{
            ConversationRef, DeliveryTarget, IdentityKind, IdentityRef, IdentityScheme,
        };
        let check = |identity: &IdentityRef, expected_kind: IdentityKind| -> Result<()> {
            if !identity.platform().as_str().eq_ignore_ascii_case("milky")
                || identity.kind() != &expected_kind
                || !matches!(
                    identity.scheme(),
                    IdentityScheme::Native | IdentityScheme::Numeric
                )
                || identity.namespace().is_some()
                || identity
                    .value()
                    .as_str()
                    .parse::<i64>()
                    .ok()
                    .is_none_or(|id| id <= 0)
            {
                return Err(NuonoError::Validation(
                    "Milky 目标身份必须为无命名空间的正整数 QQ/群 ID".into(),
                ));
            }
            Ok(())
        };
        match target {
            DeliveryTarget::Actor { actor } => check(actor, IdentityKind::User),
            DeliveryTarget::Conversation {
                conversation:
                    ConversationRef::Direct {
                        participant,
                        conversation: None,
                    },
            } => check(participant, IdentityKind::User),
            DeliveryTarget::Conversation {
                conversation: ConversationRef::Group { group },
            } => check(group, IdentityKind::Group),
            _ => Err(NuonoError::NotImplemented(
                "Milky 仅支持私聊用户与群聊目标".into(),
            )),
        }
    }

    async fn send_action(&self, action: Value) -> Result<()> {
        self.execute(action).await.map(|_| ())
    }

    async fn call_action(&self, action: Value) -> Result<Value> {
        self.execute(action).await
    }
}

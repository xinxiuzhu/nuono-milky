//! Milky 协议核心数据结构、复合消息定位符与消息段编解码。

use nuono_app::platform::UnifiedSegment;
use nuono_error::{NuonoError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;

/// Milky 消息会话场景。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MessageScene {
    Friend,
    Group,
    Temp,
}

impl MessageScene {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Friend => "friend",
            Self::Group => "group",
            Self::Temp => "temp",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "friend" | "private" | "direct" => Some(Self::Friend),
            "group" => Some(Self::Group),
            "temp" => Some(Self::Temp),
            _ => None,
        }
    }
}

impl fmt::Display for MessageScene {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Milky 原生消息定位符：`message_scene + peer_id + message_seq`。
///
/// 在 Nuono 字符串 `message_id` 中统一编码为 `"{scene}:{peer_id}:{message_seq}"`
/// （例如 `group:123456:42`），避免在协议端维护脆弱的全局整型映射表。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MessageLocator {
    pub scene: MessageScene,
    pub peer_id: i64,
    pub message_seq: i64,
}

impl MessageLocator {
    #[must_use]
    pub fn new(scene: MessageScene, peer_id: i64, message_seq: i64) -> Self {
        Self {
            scene,
            peer_id,
            message_seq,
        }
    }

    /// 将复合消息 ID 字符串解析为 `MessageLocator`。
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        let mut parts = raw.trim().split(':');
        let scene = MessageScene::parse(parts.next()?)?;
        let peer_id = parts.next()?.parse::<i64>().ok()?;
        let message_seq = parts.next()?.parse::<i64>().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            scene,
            peer_id,
            message_seq,
        })
    }

    /// 提取供 Milky `reply` 段使用的 `message_seq`；兼容复合编码与纯数字序列号。
    #[must_use]
    pub fn parse_message_seq(raw: &str) -> Option<i64> {
        Self::parse(raw)
            .map(|locator| locator.message_seq)
            .or_else(|| raw.trim().parse::<i64>().ok())
    }
}

impl fmt::Display for MessageLocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.scene, self.peer_id, self.message_seq)
    }
}

/// Milky 服务端推送的顶层事件信封。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MilkyEvent {
    pub event_type: String,
    #[serde(default)]
    pub time: i64,
    #[serde(default)]
    pub self_id: i64,
    #[serde(default)]
    pub data: Value,
}

/// Milky HTTP `/api/:api` 的统一响应信封。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApiResponse {
    pub status: String,
    #[serde(default)]
    pub retcode: i64,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

/// `get_login_info` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginInfo {
    pub uin: i64,
    #[serde(default)]
    pub nickname: String,
}

/// `message_receive` 事件携带的好友信息。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FriendEntity {
    #[serde(default)]
    pub user_id: i64,
    #[serde(default)]
    pub nickname: String,
    #[serde(default)]
    pub remark: Option<String>,
}

/// `message_receive` 事件携带的群基础信息。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupEntity {
    #[serde(default)]
    pub group_id: i64,
    #[serde(default)]
    pub group_name: String,
    #[serde(default)]
    pub member_count: Option<u64>,
    #[serde(default)]
    pub max_member_count: Option<u64>,
}

/// `message_receive` 事件携带的群成员信息。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMemberEntity {
    #[serde(default)]
    pub user_id: i64,
    #[serde(default)]
    pub group_id: Option<i64>,
    #[serde(default)]
    pub nickname: String,
    #[serde(default)]
    pub card: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
}

/// Milky 入站消息载荷（对应 `IncomingMessage`）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IncomingMessage {
    pub message_scene: MessageScene,
    pub peer_id: i64,
    pub message_seq: i64,
    pub sender_id: i64,
    #[serde(default)]
    pub time: i64,
    #[serde(default)]
    pub segments: Vec<Value>,
    #[serde(default)]
    pub friend: Option<FriendEntity>,
    #[serde(default)]
    pub group: Option<GroupEntity>,
    #[serde(default)]
    pub group_member: Option<GroupMemberEntity>,
}

/// 解析 JSON 中的整数 ID（兼容数字与十进制字符串）。
#[must_use]
pub fn json_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(num) => num.as_i64(),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// 解析 JSON 中的非空字符串。
#[must_use]
pub fn json_non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(ToOwned::to_owned)
}

/// 解析 JSON 中的非零原生 ID 字符串。
#[must_use]
pub fn json_id_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => {
            let trimmed = text.trim();
            (!trimmed.is_empty() && trimmed != "0").then(|| trimmed.to_owned())
        }
        Value::Number(num) => {
            let text = num.to_string();
            (text != "0").then_some(text)
        }
        _ => None,
    }
}

/// 将 Milky 入站消息段映射为 Nuono `UnifiedSegment`。
///
/// 未知消息段保留为 `UnifiedSegment::Custom`，保证协议向前兼容。
pub fn parse_incoming_segment(
    segment: &Value,
    scene: MessageScene,
    peer_id: i64,
) -> Option<UnifiedSegment> {
    let seg_type = segment.get("type").and_then(Value::as_str)?;
    let data = segment.get("data").unwrap_or(&Value::Null);
    match seg_type {
        "text" => Some(UnifiedSegment::Text {
            text: data
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        }),
        "mention" => {
            json_id_string(data.get("user_id")).map(|user_id| UnifiedSegment::AtUser { user_id })
        }
        "mention_all" => Some(UnifiedSegment::AtAll),
        "face" => {
            let id = json_i64(data.get("face_id").or_else(|| data.get("id")))?;
            Some(UnifiedSegment::Face { id })
        }
        "reply" => {
            let seq = json_i64(data.get("message_seq").or_else(|| data.get("id")))?;
            let message_id = MessageLocator::new(scene, peer_id, seq).to_string();
            Some(UnifiedSegment::Reply {
                message_id,
                text: None,
                sender_id: None,
                images: Vec::new(),
            })
        }
        "image" => {
            let url = json_non_empty_str(data.get("temp_url"))
                .or_else(|| json_non_empty_str(data.get("uri")))
                .or_else(|| json_non_empty_str(data.get("url")))
                .or_else(|| json_non_empty_str(data.get("resource_id")))?;
            Some(UnifiedSegment::Image { url })
        }
        "record" => {
            let url = json_non_empty_str(data.get("temp_url"))
                .or_else(|| json_non_empty_str(data.get("uri")))
                .or_else(|| json_non_empty_str(data.get("url")))
                .or_else(|| json_non_empty_str(data.get("resource_id")))?;
            Some(UnifiedSegment::Voice { url })
        }
        "video" => {
            let url = json_non_empty_str(data.get("temp_url"))
                .or_else(|| json_non_empty_str(data.get("uri")))
                .or_else(|| json_non_empty_str(data.get("url")))
                .or_else(|| json_non_empty_str(data.get("resource_id")))?;
            Some(UnifiedSegment::Video { url })
        }
        "file" => {
            let url = json_non_empty_str(data.get("temp_url"))
                .or_else(|| json_non_empty_str(data.get("file_url")))
                .or_else(|| json_non_empty_str(data.get("uri")))
                .or_else(|| json_non_empty_str(data.get("file_id")))?;
            let name = json_non_empty_str(data.get("file_name"))
                .or_else(|| json_non_empty_str(data.get("name")))
                .unwrap_or_default();
            Some(UnifiedSegment::File { url, name })
        }
        "light_app" => Some(UnifiedSegment::Custom {
            type_name: "json".to_owned(),
            data: data
                .get("json_payload")
                .and_then(Value::as_str)
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or_else(|| data.clone()),
        }),
        other => Some(UnifiedSegment::Custom {
            type_name: other.to_owned(),
            data: data.clone(),
        }),
    }
}

/// 将 Nuono 统一消息段转换为 Milky `OutgoingSegment` JSON。
pub fn encode_outgoing_segment(segment: &UnifiedSegment) -> Option<Value> {
    match segment {
        UnifiedSegment::Text { text } => Some(json!({
            "type": "text",
            "data": { "text": text }
        })),
        UnifiedSegment::At { user_id } => Some(json!({
            "type": "mention",
            "data": { "user_id": user_id }
        })),
        UnifiedSegment::AtUser { user_id } => {
            if user_id.eq_ignore_ascii_case("all") || user_id.eq_ignore_ascii_case("everyone") {
                return Some(json!({ "type": "mention_all", "data": {} }));
            }
            let uid = user_id.trim().parse::<i64>().ok()?;
            Some(json!({
                "type": "mention",
                "data": { "user_id": uid }
            }))
        }
        UnifiedSegment::AtAll => Some(json!({
            "type": "mention_all",
            "data": {}
        })),
        UnifiedSegment::Face { id } => Some(json!({
            "type": "face",
            "data": { "face_id": id.to_string() }
        })),
        UnifiedSegment::Reply { message_id, .. } => {
            let seq = MessageLocator::parse_message_seq(message_id)?;
            Some(json!({
                "type": "reply",
                "data": { "message_seq": seq }
            }))
        }
        UnifiedSegment::Image { url } => Some(json!({
            "type": "image",
            "data": { "uri": normalize_media_uri(url) }
        })),
        UnifiedSegment::Voice { url } => Some(json!({
            "type": "record",
            "data": { "uri": normalize_media_uri(url) }
        })),
        UnifiedSegment::Video { url } => Some(json!({
            "type": "video",
            "data": { "uri": normalize_media_uri(url) }
        })),
        UnifiedSegment::File { .. } => None,
        UnifiedSegment::Custom { type_name, data } => Some(json!({
            "type": type_name,
            "data": data
        })),
    }
}

/// 将运行时 JSON 消息负载（字符串或 Nuono/OneBot 消息段数组）编码为 Milky `OutgoingSegment` 列表。
///
/// # Errors
/// 当消息段包含缺失关键字段或无法解析的 ID 时返回格式错误。
pub fn encode_runtime_message(value: &Value) -> Result<Vec<Value>> {
    match value {
        Value::String(text) => Ok(vec![json!({
            "type": "text",
            "data": { "text": text }
        })]),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
                let data = item.get("data").unwrap_or(&Value::Null);
                match kind {
                    "text" => {
                        let text = data.get("text").and_then(Value::as_str).unwrap_or_default();
                        out.push(json!({ "type": "text", "data": { "text": text } }));
                    }
                    "at" | "mention" => {
                        let raw_target = data.get("user_id").or_else(|| data.get("qq"));
                        if raw_target.and_then(Value::as_str).is_some_and(|s| {
                            s.eq_ignore_ascii_case("all") || s.eq_ignore_ascii_case("everyone")
                        }) {
                            out.push(json!({ "type": "mention_all", "data": {} }));
                        } else {
                            let uid = json_i64(raw_target).ok_or_else(|| {
                                NuonoError::MessageFormat(
                                    "Milky mention 缺少有效的数字 user_id".into(),
                                )
                            })?;
                            out.push(json!({ "type": "mention", "data": { "user_id": uid } }));
                        }
                    }
                    "mention_all" => {
                        out.push(json!({ "type": "mention_all", "data": {} }));
                    }
                    "face" => {
                        let face_id =
                            json_id_string(data.get("face_id").or_else(|| data.get("id")))
                                .ok_or_else(|| {
                                    NuonoError::MessageFormat("Milky face 缺少 face_id".into())
                                })?;
                        out.push(json!({ "type": "face", "data": { "face_id": face_id } }));
                    }
                    "reply" => {
                        let seq = data
                            .get("message_seq")
                            .and_then(|v| json_i64(Some(v)))
                            .or_else(|| {
                                data.get("id")
                                    .or_else(|| data.get("message_id"))
                                    .and_then(|v| {
                                        v.as_i64().or_else(|| {
                                            v.as_str().and_then(MessageLocator::parse_message_seq)
                                        })
                                    })
                            })
                            .ok_or_else(|| {
                                NuonoError::MessageFormat(
                                    "Milky reply 缺少有效的 message_seq".into(),
                                )
                            })?;
                        out.push(json!({ "type": "reply", "data": { "message_seq": seq } }));
                    }
                    "image" => {
                        let uri = media_uri_from_data(data).ok_or_else(|| {
                            NuonoError::MessageFormat("Milky image 消息段缺少 uri/file/url".into())
                        })?;
                        let mut seg_data = serde_json::Map::new();
                        seg_data.insert("uri".into(), Value::String(uri));
                        if let Some(summary) = json_non_empty_str(data.get("summary")) {
                            seg_data.insert("summary".into(), Value::String(summary));
                        }
                        if let Some(sub_type) = json_non_empty_str(data.get("sub_type")) {
                            seg_data.insert("sub_type".into(), Value::String(sub_type));
                        }
                        out.push(json!({ "type": "image", "data": Value::Object(seg_data) }));
                    }
                    "record" | "voice" => {
                        let uri = media_uri_from_data(data).ok_or_else(|| {
                            NuonoError::MessageFormat("Milky record 消息段缺少 uri/file/url".into())
                        })?;
                        out.push(json!({ "type": "record", "data": { "uri": uri } }));
                    }
                    "video" => {
                        let uri = media_uri_from_data(data).ok_or_else(|| {
                            NuonoError::MessageFormat("Milky video 消息段缺少 uri/file/url".into())
                        })?;
                        let mut seg_data = serde_json::Map::new();
                        seg_data.insert("uri".into(), Value::String(uri));
                        if let Some(thumb) = json_non_empty_str(data.get("thumb_uri")) {
                            seg_data.insert("thumb_uri".into(), Value::String(thumb));
                        }
                        out.push(json!({ "type": "video", "data": Value::Object(seg_data) }));
                    }
                    "markdown" => {
                        let content = data
                            .get("content")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        out.push(json!({ "type": "text", "data": { "text": content } }));
                    }
                    "forward" | "light_app" => {
                        out.push(json!({ "type": kind, "data": data }));
                    }
                    other if !other.is_empty() => {
                        out.push(json!({ "type": other, "data": data }));
                    }
                    _ => {}
                }
            }
            Ok(out)
        }
        other => Ok(vec![json!({
            "type": "text",
            "data": { "text": other.to_string() }
        })]),
    }
}

/// 将 Milky 入站消息段拼装成可读纯文本摘要（供 `UnifiedMessage.content` 使用）。
#[must_use]
pub fn plain_text_summary(segments: &[UnifiedSegment]) -> String {
    let mut text = String::new();
    for segment in segments {
        if let UnifiedSegment::Text { text: chunk } = segment {
            text.push_str(chunk);
        }
    }
    text
}

/// 标准化媒体 URI；本地绝对路径自动补齐 `file://` 前缀，其余受支持 URI 原样保留。
#[must_use]
pub fn normalize_media_uri(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("base64://")
        || trimmed.starts_with("file://")
    {
        return trimmed.to_owned();
    }
    if trimmed.starts_with('/') {
        return format!("file://{trimmed}");
    }
    trimmed.to_owned()
}

fn media_uri_from_data(data: &Value) -> Option<String> {
    json_non_empty_str(data.get("uri"))
        .or_else(|| json_non_empty_str(data.get("file")))
        .or_else(|| json_non_empty_str(data.get("url")))
        .map(|raw| normalize_media_uri(&raw))
}

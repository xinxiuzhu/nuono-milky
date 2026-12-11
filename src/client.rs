//! Milky HTTP `/api/:api` 客户端与 WebSocket `/event` 地址构造器。

use crate::protocol::{ApiResponse, LoginInfo, MessageScene};
use nuono_error::{NuonoError, Result};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde_json::{Value, json};
use std::time::Duration;
use url::Url;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Milky 协议端连接配置。
#[derive(Clone)]
pub struct MilkyClientConfig {
    pub base_url: String,
    pub access_token: Option<String>,
    pub event_ws_url: Option<String>,
    pub timeout: Duration,
}

impl std::fmt::Debug for MilkyClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MilkyClientConfig")
            .field("base_url", &self.base_url)
            .field("has_access_token", &self.access_token.is_some())
            .field("event_ws_url", &self.event_ws_url)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl MilkyClientConfig {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim().trim_end_matches('/').to_owned(),
            access_token: None,
            event_ws_url: None,
            timeout: DEFAULT_TIMEOUT,
        }
    }

    pub fn with_access_token(mut self, token: Option<String>) -> Self {
        self.access_token = token
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        self
    }

    pub fn with_event_ws_url(mut self, ws_url: Option<String>) -> Self {
        self.event_ws_url = ws_url
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        self
    }
}

/// 面向 Milky 协议端的异步 HTTP 客户端。
#[derive(Clone)]
pub struct MilkyClient {
    http: reqwest::Client,
    config: MilkyClientConfig,
}

impl std::fmt::Debug for MilkyClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MilkyClient")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl MilkyClient {
    /// 创建 Milky HTTP 客户端。
    ///
    /// # Errors
    /// 当底层 HTTP 客户端初始化失败时返回错误。
    pub fn new(config: MilkyClientConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|error| {
                NuonoError::Platform(format!("初始化 Milky HTTP 客户端失败: {error}"))
            })?;
        Ok(Self { http, config })
    }

    #[must_use]
    pub fn config(&self) -> &MilkyClientConfig {
        &self.config
    }

    /// 计算事件推送 WebSocket 地址；未显式覆盖时按 `api_base_url` 派生 `{ws|wss}://.../event`。
    ///
    /// # Errors
    /// 当配置地址非法或协议不是 `http`/`https`/`ws`/`wss` 时返回校验错误。
    pub fn event_ws_url(&self) -> Result<Url> {
        if let Some(override_url) = self.config.event_ws_url.as_deref() {
            let url = Url::parse(override_url)
                .map_err(|_| NuonoError::Validation("Milky event_ws_url 地址无效".into()))?;
            if !matches!(url.scheme(), "ws" | "wss") {
                return Err(NuonoError::Validation(
                    "Milky event_ws_url 必须使用 ws 或 wss 协议".into(),
                ));
            }
            return Ok(url);
        }
        let mut url = Url::parse(&self.config.base_url)
            .map_err(|_| NuonoError::Validation("Milky api_base_url 地址无效".into()))?;
        let ws_scheme = match url.scheme() {
            "http" => "ws",
            "https" => "wss",
            other => {
                return Err(NuonoError::Validation(format!(
                    "Milky api_base_url 不支持协议 {other}"
                )));
            }
        };
        url.set_scheme(ws_scheme)
            .map_err(|()| NuonoError::Validation("无法转换 Milky WebSocket 协议头".into()))?;
        let base_path = url.path().trim_end_matches('/');
        let event_path = if base_path.is_empty() {
            "/event".to_owned()
        } else {
            format!("{base_path}/event")
        };
        url.set_path(&event_path);
        Ok(url)
    }

    /// 调用任意 Milky API（`POST /api/{endpoint}`）。
    ///
    /// 按 Milky 规范，空参数或 `null` 统一编码为空 JSON 对象 `{}`。
    ///
    /// # Errors
    /// 网络传输失败、鉴权失败（401）、接口不存在（404）或业务返回 `status != "ok"` 时返回错误。
    pub async fn call_api(&self, endpoint: &str, params: Value) -> Result<Value> {
        let endpoint = endpoint.trim().trim_start_matches('/');
        if endpoint.is_empty()
            || endpoint.contains('/')
            || endpoint.contains("..")
            || !endpoint
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(NuonoError::Validation(format!(
                "Milky API 名称非法: {endpoint}"
            )));
        }
        let body = if params.is_object() {
            params
        } else {
            json!({})
        };
        let url = format!("{}/api/{endpoint}", self.config.base_url);
        let mut request = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .json(&body);
        if let Some(token) = self.config.access_token.as_deref() {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let response = request.send().await.map_err(|error| {
            NuonoError::Platform(format!("调用 Milky API `{endpoint}` 失败: {error}"))
        })?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(NuonoError::Unauthorized(format!(
                "Milky API `{endpoint}` 鉴权失败（401），请检查 access_token"
            )));
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(NuonoError::NotImplemented(format!(
                "Milky 协议端未实现 API `{endpoint}`（404）"
            )));
        }
        if !status.is_success() {
            return Err(NuonoError::Platform(format!(
                "Milky API `{endpoint}` 返回异常 HTTP 状态码 {}",
                status.as_u16()
            )));
        }
        let envelope: ApiResponse = response.json().await.map_err(|error| {
            NuonoError::Platform(format!("解析 Milky API `{endpoint}` 响应失败: {error}"))
        })?;
        if envelope.status != "ok" || envelope.retcode != 0 {
            let detail = envelope
                .message
                .as_deref()
                .map(str::trim)
                .filter(|msg| !msg.is_empty())
                .unwrap_or("协议端返回失败");
            return Err(NuonoError::Platform(format!(
                "Milky API `{endpoint}` 执行失败（retcode={}）：{detail}",
                envelope.retcode
            )));
        }
        Ok(envelope.data.unwrap_or(Value::Null))
    }

    pub async fn get_login_info(&self) -> Result<LoginInfo> {
        let data = self.call_api("get_login_info", json!({})).await?;
        serde_json::from_value(data).map_err(|error| {
            NuonoError::Platform(format!("解析 Milky get_login_info 失败: {error}"))
        })
    }

    pub async fn send_group_message(&self, group_id: i64, message: Vec<Value>) -> Result<Value> {
        self.call_api(
            "send_group_message",
            json!({
                "group_id": group_id,
                "message": message,
            }),
        )
        .await
    }

    pub async fn send_private_message(&self, user_id: i64, message: Vec<Value>) -> Result<Value> {
        self.call_api(
            "send_private_message",
            json!({
                "user_id": user_id,
                "message": message,
            }),
        )
        .await
    }

    pub async fn recall_group_message(&self, group_id: i64, message_seq: i64) -> Result<Value> {
        self.call_api(
            "recall_group_message",
            json!({
                "group_id": group_id,
                "message_seq": message_seq,
            }),
        )
        .await
    }

    pub async fn recall_private_message(&self, user_id: i64, message_seq: i64) -> Result<Value> {
        self.call_api(
            "recall_private_message",
            json!({
                "user_id": user_id,
                "message_seq": message_seq,
            }),
        )
        .await
    }

    pub async fn get_message(
        &self,
        scene: MessageScene,
        peer_id: i64,
        message_seq: i64,
    ) -> Result<Value> {
        self.call_api(
            "get_message",
            json!({
                "message_scene": scene.as_str(),
                "peer_id": peer_id,
                "message_seq": message_seq,
            }),
        )
        .await
    }

    pub async fn get_group_list(&self, no_cache: bool) -> Result<Value> {
        self.call_api("get_group_list", json!({ "no_cache": no_cache }))
            .await
    }

    pub async fn get_group_info(&self, group_id: i64, no_cache: bool) -> Result<Value> {
        self.call_api(
            "get_group_info",
            json!({ "group_id": group_id, "no_cache": no_cache }),
        )
        .await
    }

    pub async fn get_group_member_list(&self, group_id: i64, no_cache: bool) -> Result<Value> {
        self.call_api(
            "get_group_member_list",
            json!({ "group_id": group_id, "no_cache": no_cache }),
        )
        .await
    }

    pub async fn get_group_member_info(
        &self,
        group_id: i64,
        user_id: i64,
        no_cache: bool,
    ) -> Result<Value> {
        self.call_api(
            "get_group_member_info",
            json!({
                "group_id": group_id,
                "user_id": user_id,
                "no_cache": no_cache,
            }),
        )
        .await
    }

    pub async fn get_friend_list(&self, no_cache: bool) -> Result<Value> {
        self.call_api("get_friend_list", json!({ "no_cache": no_cache }))
            .await
    }

    pub async fn set_group_member_mute(
        &self,
        group_id: i64,
        user_id: i64,
        duration: i64,
    ) -> Result<Value> {
        self.call_api(
            "set_group_member_mute",
            json!({
                "group_id": group_id,
                "user_id": user_id,
                "duration": duration,
            }),
        )
        .await
    }

    pub async fn kick_group_member(
        &self,
        group_id: i64,
        user_id: i64,
        reject_add_request: bool,
    ) -> Result<Value> {
        self.call_api(
            "kick_group_member",
            json!({
                "group_id": group_id,
                "user_id": user_id,
                "reject_add_request": reject_add_request,
            }),
        )
        .await
    }

    pub async fn set_group_member_card(
        &self,
        group_id: i64,
        user_id: i64,
        card: &str,
    ) -> Result<Value> {
        self.call_api(
            "set_group_member_card",
            json!({
                "group_id": group_id,
                "user_id": user_id,
                "card": card,
            }),
        )
        .await
    }

    pub async fn set_group_member_admin(
        &self,
        group_id: i64,
        user_id: i64,
        is_set: bool,
    ) -> Result<Value> {
        self.call_api(
            "set_group_member_admin",
            json!({
                "group_id": group_id,
                "user_id": user_id,
                "is_set": is_set,
            }),
        )
        .await
    }

    pub async fn quit_group(&self, group_id: i64) -> Result<Value> {
        self.call_api("quit_group", json!({ "group_id": group_id }))
            .await
    }

    pub async fn send_profile_like(&self, user_id: i64, count: i32) -> Result<Value> {
        self.call_api(
            "send_profile_like",
            json!({
                "user_id": user_id,
                "count": count,
            }),
        )
        .await
    }

    pub async fn upload_group_file(
        &self,
        group_id: i64,
        file_uri: &str,
        file_name: &str,
        parent_folder_id: Option<&str>,
    ) -> Result<Value> {
        let mut params = serde_json::Map::new();
        params.insert("group_id".into(), json!(group_id));
        params.insert("file_uri".into(), json!(file_uri));
        params.insert("file_name".into(), json!(file_name));
        if let Some(folder) = parent_folder_id {
            params.insert("parent_folder_id".into(), json!(folder));
        }
        self.call_api("upload_group_file", Value::Object(params))
            .await
    }

    pub async fn upload_private_file(
        &self,
        user_id: i64,
        file_uri: &str,
        file_name: &str,
    ) -> Result<Value> {
        self.call_api(
            "upload_private_file",
            json!({
                "user_id": user_id,
                "file_uri": file_uri,
                "file_name": file_name,
            }),
        )
        .await
    }
}

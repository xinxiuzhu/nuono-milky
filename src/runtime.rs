//! Milky 源码适配器宿主注册入口、连接生命周期管理与 WebSocket/Webhook 双模式事件循环。

use crate::{
    actions::MilkyActionSink,
    adapter::MilkyAdapter,
    client::{MilkyClient, MilkyClientConfig},
    protocol::MilkyEvent,
};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nuono_adapter::{
    AdapterDescriptor, AdapterHost, AdapterInstanceConfig, AdapterProvider, AdapterRequest,
    AdapterResponse, AdapterRuntime, BackoffPolicy, BotIdentity, BotProfile, ConfigField,
    ConfigFieldOption, DomainEvent, DomainModelError, NuonoError, PlatformAdapter, Result,
    RuntimeActionSink, RuntimeBotRoute, RuntimeStatus, UnifiedEvent, constant_time_eq,
    ingress_path,
};
use serde_json::{Value, json};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::{
    Message as WsMessage, client::IntoClientRequest, http::HeaderValue,
};
use url::Url;

const DEFAULT_API_BASE_URL: &str = "http://127.0.0.1:3000";

/// Nuono 静态链接适配器工厂入口。
pub fn nuono_create_adapter() -> Arc<dyn AdapterProvider> {
    Arc::new(MilkyProvider)
}

struct MilkyProvider;

#[async_trait]
impl AdapterProvider for MilkyProvider {
    fn descriptor(&self) -> AdapterDescriptor {
        let options = |items: &[(&str, &str)]| {
            items
                .iter()
                .map(|(label, value)| ConfigFieldOption {
                    label: (*label).into(),
                    value: (*value).into(),
                })
                .collect()
        };
        AdapterDescriptor {
            id: "milky".into(),
            platform: "milky".into(),
            display_name: "Milky (QQ)".into(),
            description: "Milky 协议适配器（支持 Lagrange.Milky、LLBot、Yogurt 等 NTQQ 协议端，提供强类型 HTTP API 与 WebSocket/Webhook 事件接入）".into(),
            supports_multiple_instances: true,
            fields: vec![
                ConfigField::select(
                    "connection_mode",
                    "事件接入方式",
                    "推荐使用 WebSocket 主动订阅协议端 /event 事件流；如协议端仅配置了 Webhook 推送，可切换为 HTTP Webhook 回调",
                    "websocket",
                    options(&[
                        ("WebSocket 事件流（推荐）", "websocket"),
                        ("HTTP Webhook 回调", "webhook"),
                    ]),
                )
                .required(),
                ConfigField::text(
                    "api_base_url",
                    "协议端地址",
                    "Milky HTTP 服务根地址（不含 /api 或 /event 后缀），例如 http://127.0.0.1:3000",
                    DEFAULT_API_BASE_URL,
                )
                .required(),
                ConfigField::password(
                    "access_token",
                    "Access Token",
                    "可选；若协议端启用了鉴权则填写，编辑时留空保持原值",
                ),
                ConfigField::text(
                    "event_ws_url",
                    "自定义事件 WebSocket 地址",
                    "留空时自动由协议端地址派生为 ws(s)://<host>/event",
                    "",
                )
                .with_section("advanced"),
            ],
            secret_fields: vec!["access_token".into()],
        }
    }

    fn validate_config(&self, config: &Value) -> Result<()> {
        let base_raw = config
            .get("api_base_url")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        let base_url = Url::parse(base_raw)
            .map_err(|_| NuonoError::Validation("Milky 协议端地址格式无效".into()))?;
        if !matches!(base_url.scheme(), "http" | "https")
            || base_url.host_str().is_none()
            || !base_url.username().is_empty()
            || base_url.password().is_some()
        {
            return Err(NuonoError::Validation(
                "Milky 协议端地址必须是不含凭据的 HTTP(S) URL".into(),
            ));
        }

        if let Some(ws_raw) = config
            .get("event_ws_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let ws_url = Url::parse(ws_raw).map_err(|_| {
                NuonoError::Validation("Milky 自定义 WebSocket 地址格式无效".into())
            })?;
            if !matches!(ws_url.scheme(), "ws" | "wss")
                || ws_url.host_str().is_none()
                || !ws_url.username().is_empty()
                || ws_url.password().is_some()
            {
                return Err(NuonoError::Validation(
                    "Milky 自定义 WebSocket 地址必须是不含凭据的 WS(S) URL".into(),
                ));
            }
        }
        Ok(())
    }

    fn exclusive_key(&self, config: &Value) -> Option<String> {
        let base = config
            .get("api_base_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        Some(base.trim_end_matches('/').to_ascii_lowercase())
    }

    fn callback_path(&self, instance: &str, config: &Value) -> Option<String> {
        (config.get("connection_mode").and_then(Value::as_str) == Some("webhook"))
            .then(|| ingress_path("milky", instance))
    }

    fn avatar_source(
        &self,
        request: &nuono_app::media::UserAvatarRequest,
    ) -> Result<Option<String>> {
        crate::avatar::user_avatar_source(request)
    }

    fn normalize(
        &self,
        bot: &BotIdentity,
        event: &UnifiedEvent,
        received_at: chrono::DateTime<chrono::Utc>,
    ) -> std::result::Result<DomainEvent, DomainModelError> {
        crate::normalization::normalize_event(bot, event, received_at)
    }

    async fn create(
        &self,
        config: AdapterInstanceConfig,
        host: Arc<dyn AdapterHost>,
    ) -> Result<Arc<dyn AdapterRuntime>> {
        self.validate_config(&config.config)?;
        let api_base = config.required("api_base_url")?;
        let access_token = config
            .secrets
            .get("access_token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let event_ws_url = config
            .config
            .get("event_ws_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let webhook =
            config.config.get("connection_mode").and_then(Value::as_str) == Some("webhook");

        let client_config = MilkyClientConfig::new(api_base)
            .with_access_token(access_token.clone())
            .with_event_ws_url(event_ws_url);
        let client = MilkyClient::new(client_config)?;
        let adapter = Arc::new(MilkyAdapter::new());
        let online = Arc::new(AtomicBool::new(false));
        let sink: Arc<dyn RuntimeActionSink> =
            Arc::new(MilkyActionSink::new(client.clone(), online.clone()));

        Ok(Arc::new(MilkyRuntime {
            instance_id: config.id,
            adapter,
            client,
            host,
            sink,
            online,
            webhook,
            access_token,
            profile: RwLock::new(BotProfile::default()),
            route: RwLock::new(None),
            last_event: RwLock::new(None),
            last_error: RwLock::new(None),
        }))
    }
}

struct MilkyRuntime {
    instance_id: String,
    adapter: Arc<MilkyAdapter>,
    client: MilkyClient,
    host: Arc<dyn AdapterHost>,
    sink: Arc<dyn RuntimeActionSink>,
    online: Arc<AtomicBool>,
    webhook: bool,
    access_token: Option<String>,
    profile: RwLock<BotProfile>,
    route: RwLock<Option<RuntimeBotRoute>>,
    last_event: RwLock<Option<String>>,
    last_error: RwLock<Option<String>>,
}

async fn wait_stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|flag| *flag).await;
}

impl MilkyRuntime {
    fn set_last_error(&self, message: Option<String>) {
        *self
            .last_error
            .write()
            .expect("milky last_error lock poisoned") = message;
    }

    fn record_event_timestamp(&self) {
        *self
            .last_event
            .write()
            .expect("milky last_event lock poisoned") = Some(chrono::Utc::now().to_rfc3339());
    }

    fn current_route(&self) -> Option<RuntimeBotRoute> {
        self.route
            .read()
            .expect("milky route lock poisoned")
            .clone()
    }

    async fn fetch_and_bind_login_info(&self) -> Result<RuntimeBotRoute> {
        let info = self.client.get_login_info().await?;
        if info.uin <= 0 {
            return Err(NuonoError::Platform(
                "Milky get_login_info 返回了无效的机器人 QQ 号".into(),
            ));
        }
        self.adapter.set_self_id(info.uin);
        let name = (!info.nickname.trim().is_empty()).then(|| info.nickname.trim().to_owned());
        let avatar_url = crate::avatar::bot_avatar_url(info.uin);
        *self.profile.write().expect("milky profile lock poisoned") =
            BotProfile { name, avatar_url };
        let route = RuntimeBotRoute::new("milky", &self.instance_id, info.uin.to_string());
        *self.route.write().expect("milky route lock poisoned") = Some(route.clone());
        Ok(route)
    }

    async fn dispatch_event(&self, event: MilkyEvent, route: &RuntimeBotRoute) -> Result<()> {
        let unified = self.adapter.convert_event(event)?;
        self.record_event_timestamp();
        self.host
            .submit(unified, self.sink.clone(), route.clone())
            .await
    }

    async fn run_ws_once(
        &self,
        ws_url: &Url,
        route: &RuntimeBotRoute,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let mut request = ws_url.as_str().into_client_request().map_err(|error| {
            NuonoError::Validation(format!("构造 Milky WebSocket 请求失败: {error}"))
        })?;
        if let Some(token) = self.access_token.as_deref() {
            let header_val = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                NuonoError::Validation("Milky access_token 含非法 HTTP 头字符".into())
            })?;
            request.headers_mut().insert("Authorization", header_val);
        }

        let (ws_stream, _) = tokio::select! {
            biased;
            () = wait_stopped(stop) => return Ok(()),
            connected = tokio_tungstenite::connect_async(request) => {
                connected.map_err(|error| {
                    NuonoError::Platform(format!("连接 Milky WebSocket 事件流失败: {error}"))
                })?
            }
        };

        self.online.store(true, Ordering::Release);
        self.set_last_error(None);
        tracing::info!(
            instance = %self.instance_id,
            bot_id = %route.bot_self_id,
            url = %ws_url,
            "Milky WebSocket 事件流已连接"
        );

        let (mut write, mut read) = ws_stream.split();
        let outcome: Result<()> = loop {
            tokio::select! {
                biased;
                () = wait_stopped(stop) => {
                    let _ = write.send(WsMessage::Close(None)).await;
                    break Ok(());
                }
                next = read.next() => {
                    match next {
                        Some(Ok(WsMessage::Text(text))) => {
                            match serde_json::from_str::<MilkyEvent>(&text) {
                                Ok(event) => {
                                    if let Err(error) = self.dispatch_event(event, route).await {
                                        tracing::warn!(
                                            instance = %self.instance_id,
                                            kind = error.kind(),
                                            "Milky 入站事件提交失败"
                                        );
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(
                                        instance = %self.instance_id,
                                        %error,
                                        "忽略无法解析的 Milky 事件帧"
                                    );
                                }
                            }
                        }
                        Some(Ok(WsMessage::Ping(payload))) => {
                            let _ = write.send(WsMessage::Pong(payload)).await;
                        }
                        Some(Ok(WsMessage::Close(frame))) => {
                            let reason = frame
                                .map(|f| format!("{} {}", f.code, f.reason))
                                .unwrap_or_else(|| "服务端主动关闭".into());
                            break Err(NuonoError::Platform(format!(
                                "Milky WebSocket 连接已关闭（{reason}）"
                            )));
                        }
                        Some(Ok(_)) => {}
                        Some(Err(error)) => {
                            break Err(NuonoError::Platform(format!(
                                "Milky WebSocket 读取异常: {error}"
                            )));
                        }
                        None => {
                            break Err(NuonoError::Platform("Milky WebSocket 事件流已断开".into()));
                        }
                    }
                }
            }
        };
        self.online.store(false, Ordering::Release);
        outcome
    }
}

#[async_trait]
impl AdapterRuntime for MilkyRuntime {
    fn platform(&self) -> Arc<dyn PlatformAdapter> {
        self.adapter.clone()
    }

    fn status(&self) -> RuntimeStatus {
        RuntimeStatus {
            connected: self.online.load(Ordering::Acquire),
            last_event_at: self
                .last_event
                .read()
                .expect("milky last_event lock poisoned")
                .clone(),
            last_error: self
                .last_error
                .read()
                .expect("milky last_error lock poisoned")
                .clone(),
        }
    }

    fn profile(&self) -> BotProfile {
        self.profile
            .read()
            .expect("milky profile lock poisoned")
            .clone()
    }

    async fn run(&self, mut stop: watch::Receiver<bool>) -> Result<()> {
        if *stop.borrow() {
            return Ok(());
        }
        let route = tokio::select! {
            biased;
            () = wait_stopped(&mut stop) => return Ok(()),
            login = self.fetch_and_bind_login_info() => match login {
                Ok(route) => route,
                Err(error) => {
                    self.set_last_error(Some(error.to_string()));
                    return Err(error);
                }
            }
        };
        let _lease = self.host.register_route(route.clone(), self.sink.clone())?;

        if self.webhook {
            self.online.store(true, Ordering::Release);
            self.set_last_error(None);
            while !*stop.borrow_and_update() && stop.changed().await.is_ok() {}
        } else {
            let ws_url = self.client.event_ws_url()?;
            let policy = BackoffPolicy::default();
            let mut backoff = policy.initial;
            while !*stop.borrow_and_update() {
                let started = std::time::Instant::now();
                let res = self.run_ws_once(&ws_url, &route, &mut stop).await;
                if *stop.borrow() {
                    break;
                }
                if started.elapsed() > policy.stable_after {
                    backoff = policy.initial;
                }
                if let Err(error) = res {
                    self.set_last_error(Some(error.to_string()));
                    tracing::warn!(
                        instance = %self.instance_id,
                        %error,
                        retry_in = ?backoff,
                        "Milky WebSocket 连接断开，准备按退避策略重连"
                    );
                }
                tokio::select! {
                    biased;
                    () = wait_stopped(&mut stop) => break,
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(policy.max);
            }
        }

        self.online.store(false, Ordering::Release);
        self.host.shutdown_ingress().await;
        Ok(())
    }

    async fn handle_request(&self, request: AdapterRequest) -> Result<AdapterResponse> {
        if !self.webhook || !self.online.load(Ordering::Acquire) {
            return Err(NuonoError::NotFound("Milky Webhook 实例未运行".into()));
        }
        if request.method != "POST" {
            return Ok(AdapterResponse::empty(405));
        }
        if let Some(expected_token) = self.access_token.as_deref() {
            let provided = request
                .header("authorization")
                .and_then(|value| value.strip_prefix("Bearer "))
                .unwrap_or_default();
            if !constant_time_eq(provided.as_bytes(), expected_token.as_bytes()) {
                return Err(NuonoError::Unauthorized(
                    "Milky Webhook 鉴权令牌无效".into(),
                ));
            }
        }
        let Some(route) = self.current_route() else {
            return Err(NuonoError::Platform(
                "Milky 实例尚未完成登录信息初始化".into(),
            ));
        };
        let event: MilkyEvent = serde_json::from_slice(&request.body)?;
        self.dispatch_event(event, &route).await?;
        AdapterResponse::json(200, &json!({ "status": "ok" }))
    }
}

//! Nuono 的 Milky 协议适配器。
//!
//! 对接遵循 Milky 标准的 QQ 协议端：通过 HTTP `POST /api/:api` 执行动作，
//! 通过 WebSocket `/event` 或 HTTP Webhook 接收强类型事件，并归一化为 Nuono 统一模型。

pub mod actions;
pub mod adapter;
pub mod avatar;
pub mod client;
pub mod normalization;
pub mod protocol;
mod runtime;

pub use actions::MilkyActionSink;
pub use adapter::MilkyAdapter;
pub use client::{MilkyClient, MilkyClientConfig};
pub use protocol::{MessageLocator, MessageScene, MilkyEvent};
pub use runtime::nuono_create_adapter;

# nuono-milky

Nuono 的 [Milky](https://github.com/SaltifyDev/milky) 协议适配器，面向现代 NTQQ 协议端（如 Lagrange.Milky、LLBot、Yogurt 等）。

## 核心特性

- **强类型 HTTP `/api` 调用**：完整适配消息收发、撤回、历史消息查询、群管理（群列表、群信息、群成员、禁言、踢人、改名片、设管理、退群）、好友/加群审批、戳一戳、点赞与文件上传，并支持任意 Milky 原生 API 透传。
- **双模式事件接入**：支持主动连接协议端 WebSocket `/event` 事件流（内置指数退避重连），以及 HTTP Webhook 回调（`/ingress/milky/<实例ID>`）。
- **原生消息定位**：直接采用 Milky 的 `message_scene + peer_id + message_seq` 组合编码（如 `group:123456:42`），无需伪造全局整型 `message_id` 映射表。
- **后台开箱集成**：支持 Nuono 管理后台一键同步群列表、查看群成员、代发消息、禁言踢人及私聊助手同步。

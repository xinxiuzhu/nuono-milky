//! Milky 适配器协议编解码、事件归一化、头像解析与宿主注册契约测试。

use nuono_adapter::{
    AdapterFactory, AdapterRegistry, BotIdentity, Platform, PlatformAdapter, UnifiedEvent,
};
use nuono_app::media::UserAvatarRequest;
use nuono_app::platform::normalization::{
    ConversationRef, DeliveryTarget, IdentityKind, IdentityRef, IdentityScheme, NoticeKind, Utc,
};
use nuono_app::platform::{Action, ActionTarget, MessageType, UnifiedSegment};
use nuono_app::transport::RuntimeActionSink;
use nuono_milky::{
    MessageLocator, MessageScene, MilkyActionSink, MilkyAdapter, MilkyClient, MilkyClientConfig,
    avatar, normalization, nuono_create_adapter, protocol,
};
use serde_json::json;
use std::sync::{Arc, atomic::AtomicBool};

fn milky_bot() -> BotIdentity {
    BotIdentity::new(
        "milky-main",
        IdentityRef::new(
            Platform::parse("milky"),
            IdentityKind::Bot,
            IdentityScheme::Native,
            "100001",
            None::<String>,
        )
        .unwrap(),
        None,
    )
    .unwrap()
}

#[test]
fn provider_descriptor_validates_and_registers_cleanly() {
    let provider = nuono_create_adapter();
    let descriptor = provider.descriptor();
    descriptor.validate().expect("Milky descriptor 应合法");
    assert_eq!(descriptor.id, "milky");
    assert_eq!(descriptor.platform, "milky");
    assert!(provider.supports_instances());
    assert!(provider.legacy_codec().is_none());

    let registry = AdapterRegistry::new([nuono_create_adapter as AdapterFactory])
        .expect("Milky 适配器应成功注册");
    assert!(registry.get("milky").is_some());
    assert!(registry.for_platform("milky").is_some());

    // 校验合法配置与非法配置
    provider
        .validate_config(&json!({
            "connection_mode": "websocket",
            "api_base_url": "http://127.0.0.1:3000"
        }))
        .expect("标准配置应通过校验");
    assert!(
        provider
            .validate_config(&json!({
                "api_base_url": "http://user:pass@127.0.0.1:3000"
            }))
            .is_err()
    );
    assert!(
        provider
            .validate_config(&json!({
                "api_base_url": "http://127.0.0.1:3000",
                "event_ws_url": "http://127.0.0.1:3000/event"
            }))
            .is_err()
    );

    assert_eq!(
        provider.callback_path("inst-1", &json!({"connection_mode": "webhook"})),
        Some("/ingress/milky/inst-1".into())
    );
    assert_eq!(
        provider.callback_path("inst-1", &json!({"connection_mode": "websocket"})),
        None
    );
    assert_eq!(
        provider.exclusive_key(&json!({"api_base_url": "HTTP://127.0.0.1:3000/"})),
        Some("http://127.0.0.1:3000".into())
    );
}

#[test]
fn message_locator_roundtrips_and_derives_ws_url() {
    let locator = MessageLocator::new(MessageScene::Group, 987654, 42);
    assert_eq!(locator.to_string(), "group:987654:42");
    assert_eq!(MessageLocator::parse("group:987654:42"), Some(locator));
    assert_eq!(
        MessageLocator::parse_message_seq("group:987654:42"),
        Some(42)
    );
    assert_eq!(MessageLocator::parse_message_seq("42"), Some(42));
    assert_eq!(MessageLocator::parse("invalid"), None);

    let http_client = MilkyClient::new(MilkyClientConfig::new("http://127.0.0.1:3000")).unwrap();
    assert_eq!(
        http_client.event_ws_url().unwrap().as_str(),
        "ws://127.0.0.1:3000/event"
    );
    let https_subpath =
        MilkyClient::new(MilkyClientConfig::new("https://bot.example.com/milky/")).unwrap();
    assert_eq!(
        https_subpath.event_ws_url().unwrap().as_str(),
        "wss://bot.example.com/milky/event"
    );
    let custom_ws = MilkyClient::new(
        MilkyClientConfig::new("http://127.0.0.1:3000")
            .with_event_ws_url(Some("ws://127.0.0.1:3001/custom-events".into())),
    )
    .unwrap();
    assert_eq!(
        custom_ws.event_ws_url().unwrap().as_str(),
        "ws://127.0.0.1:3001/custom-events"
    );
}

#[test]
fn parses_and_normalizes_group_and_friend_messages() {
    let adapter = MilkyAdapter::new();
    let bot = milky_bot();
    let now = Utc::now();

    let group_raw = json!({
        "event_type": "message_receive",
        "time": 1700000100,
        "self_id": 100001,
        "data": {
            "message_scene": "group",
            "peer_id": 888001,
            "message_seq": 77,
            "sender_id": 200002,
            "time": 1700000100,
            "group": {
                "group_id": 888001,
                "group_name": "Milky 测试群"
            },
            "group_member": {
                "user_id": 200002,
                "nickname": "小明",
                "card": "群名片小明",
                "role": "ADMIN"
            },
            "segments": [
                { "type": "reply", "data": { "message_seq": 70 } },
                { "type": "mention", "data": { "user_id": 100001 } },
                { "type": "mention_all", "data": {} },
                { "type": "text", "data": { "text": "你好 Milky" } },
                { "type": "image", "data": { "resource_id": "res-1", "temp_url": "https://cdn.example/a.png" } },
                { "type": "record", "data": { "temp_url": "https://cdn.example/v.amr" } },
                { "type": "video", "data": { "temp_url": "https://cdn.example/m.mp4" } },
                { "type": "file", "data": { "file_id": "fid-1", "file_name": "report.pdf", "file_url": "https://cdn.example/report.pdf" } }
            ]
        }
    });

    let unified = adapter
        .parse_incoming(&group_raw.to_string())
        .expect("群消息应解析成功");
    let UnifiedEvent::Message(msg) = &unified else {
        panic!("应为 Message 事件");
    };
    assert_eq!(msg.message_id, "group:888001:77");
    assert_eq!(msg.message_type, MessageType::Group);
    assert_eq!(msg.sub_type, "group");
    assert_eq!(msg.group_id, Some(888001));
    assert_eq!(msg.sender.user_id, "200002");
    assert_eq!(msg.sender.nickname.as_deref(), Some("小明"));
    assert_eq!(msg.sender.card.as_deref(), Some("群名片小明"));
    assert_eq!(msg.sender.role.as_deref(), Some("admin"));
    assert_eq!(msg.content, "你好 Milky");
    assert!(matches!(
        &msg.segments[0],
        UnifiedSegment::Reply { message_id, .. } if message_id == "group:888001:70"
    ));
    assert!(matches!(
        &msg.segments[1],
        UnifiedSegment::AtUser { user_id } if user_id == "100001"
    ));
    assert!(matches!(&msg.segments[2], UnifiedSegment::AtAll));
    assert!(matches!(
        &msg.segments[4],
        UnifiedSegment::Image { url } if url == "https://cdn.example/a.png"
    ));

    let domain = normalization::normalize_event(&bot, &unified, now).expect("群消息应归一化成功");
    assert_eq!(domain.bot.platform().as_str(), "milky");
    assert_eq!(domain.actor.as_ref().unwrap().value().as_str(), "200002");
    assert!(matches!(
        domain.conversation,
        Some(ConversationRef::Group { ref group }) if group.value().as_str() == "888001"
    ));
    assert_eq!(
        domain
            .message()
            .expect("应为消息领域事件")
            .message_id
            .as_str(),
        "group:888001:77"
    );

    // 头像解析
    let avatar_req = UserAvatarRequest {
        identity: domain.actor.unwrap(),
        size: 256,
        max_bytes: 1024,
        source_hint: None,
    };
    assert_eq!(
        avatar::user_avatar_source(&avatar_req).unwrap().as_deref(),
        Some("https://q1.qlogo.cn/g?b=qq&nk=200002&s=640")
    );

    // 好友私聊消息
    let friend_raw = json!({
        "event_type": "message_receive",
        "time": 1700000200,
        "self_id": 100001,
        "data": {
            "message_scene": "friend",
            "peer_id": 200003,
            "message_seq": 9,
            "sender_id": 200003,
            "time": 1700000200,
            "friend": {
                "user_id": 200003,
                "nickname": "小红",
                "remark": "红姐"
            },
            "segments": [
                { "type": "text", "data": { "text": "私聊你好" } }
            ]
        }
    });
    let friend_unified = adapter.parse_incoming(&friend_raw.to_string()).unwrap();
    let friend_domain = normalization::normalize_event(&bot, &friend_unified, now).unwrap();
    assert!(matches!(
        friend_domain.conversation,
        Some(ConversationRef::Direct { ref participant, .. }) if participant.value().as_str() == "200003"
    ));
}

#[test]
fn parses_notices_requests_and_unknown_events_gracefully() {
    let adapter = MilkyAdapter::new();
    let bot = milky_bot();
    let now = Utc::now();

    let member_join = adapter
        .parse_incoming(
            &json!({
                "event_type": "group_member_increase",
                "time": 1700000300,
                "self_id": 100001,
                "data": {
                    "group_id": 888001,
                    "user_id": 200005,
                    "operator_id": 200001
                }
            })
            .to_string(),
        )
        .unwrap();
    let domain = normalization::normalize_event(&bot, &member_join, now).unwrap();
    assert_eq!(domain.notice(), Some(&NoticeKind::MemberJoined));
    assert_eq!(domain.actor.as_ref().unwrap().value().as_str(), "200001");
    assert_eq!(domain.target.as_ref().unwrap().value().as_str(), "200005");

    let bot_left = adapter
        .parse_incoming(
            &json!({
                "event_type": "group_member_decrease",
                "time": 1700000301,
                "self_id": 100001,
                "data": {
                    "group_id": 888001,
                    "user_id": 100001,
                    "operator_id": 200001
                }
            })
            .to_string(),
        )
        .unwrap();
    let domain = normalization::normalize_event(&bot, &bot_left, now).unwrap();
    assert_eq!(domain.notice(), Some(&NoticeKind::BotLeft));
    assert_eq!(domain.target.as_ref(), Some(&bot.account_id));

    let group_poke = adapter
        .parse_incoming(
            &json!({
                "event_type": "group_nudge",
                "time": 1700000302,
                "self_id": 100001,
                "data": {
                    "group_id": 888001,
                    "sender_id": 200002,
                    "receiver_id": 100001
                }
            })
            .to_string(),
        )
        .unwrap();
    let domain = normalization::normalize_event(&bot, &group_poke, now).unwrap();
    assert_eq!(domain.notice(), Some(&NoticeKind::Poke));
    assert_eq!(domain.actor.as_ref().unwrap().value().as_str(), "200002");
    assert_eq!(domain.target.as_ref(), Some(&bot.account_id));

    let future_event = adapter
        .parse_incoming(
            &json!({
                "event_type": "group_message_reaction",
                "time": 1700000303,
                "self_id": 100001,
                "data": {
                    "group_id": 888001,
                    "user_id": 200002,
                    "face_id": "128"
                }
            })
            .to_string(),
        )
        .unwrap();
    let domain = normalization::normalize_event(&bot, &future_event, now).unwrap();
    assert!(matches!(
        domain.notice(),
        Some(NoticeKind::Custom { kind, .. }) if kind == "group_message_reaction"
    ));

    let req = adapter
        .parse_incoming(
            &json!({
                "event_type": "group_join_request",
                "time": 1700000304,
                "self_id": 100001,
                "data": {
                    "group_id": 888001,
                    "initiator_id": 200009,
                    "notification_seq": 55
                }
            })
            .to_string(),
        )
        .unwrap();
    assert!(matches!(
        req,
        UnifiedEvent::Request(ref r) if r.request_type == "group" && r.sub_type == "add"
    ));
}

#[test]
fn encodes_runtime_segments_and_actions_to_milky_format() {
    let encoded = protocol::encode_runtime_message(&json!([
        { "type": "reply", "data": { "id": "group:888001:42" } },
        { "type": "at", "data": { "qq": "200002" } },
        { "type": "at", "data": { "qq": "all" } },
        { "type": "text", "data": { "text": " 看看图片" } },
        { "type": "image", "data": { "file": "base64://AAAA" } },
        { "type": "record", "data": { "file": "/tmp/a.amr" } }
    ]))
    .expect("消息段编码应成功");

    assert_eq!(
        encoded[0],
        json!({ "type": "reply", "data": { "message_seq": 42 } })
    );
    assert_eq!(
        encoded[1],
        json!({ "type": "mention", "data": { "user_id": 200002 } })
    );
    assert_eq!(encoded[2], json!({ "type": "mention_all", "data": {} }));
    assert_eq!(
        encoded[3],
        json!({ "type": "text", "data": { "text": " 看看图片" } })
    );
    assert_eq!(
        encoded[4],
        json!({ "type": "image", "data": { "uri": "base64://AAAA" } })
    );
    assert_eq!(
        encoded[5],
        json!({ "type": "record", "data": { "uri": "file:///tmp/a.amr" } })
    );

    let adapter = MilkyAdapter::new();
    let recall = adapter.build_action(&Action::DeleteMessage {
        message_id: "group:888001:42".into(),
    });
    assert_eq!(
        recall,
        json!({
            "action": "recall_group_message",
            "params": { "group_id": 888001, "message_seq": 42 }
        })
    );

    let send = adapter.build_action(&Action::SendMessage {
        target: ActionTarget::Group { group_id: 888001 },
        message: vec![UnifiedSegment::Text { text: "hi".into() }],
    });
    assert_eq!(
        send,
        json!({
            "action": "send_group_message",
            "params": {
                "group_id": 888001,
                "message": [{ "type": "text", "data": { "text": "hi" } }]
            }
        })
    );
}

#[tokio::test]
async fn sink_validates_milky_native_targets() {
    let client = MilkyClient::new(MilkyClientConfig::new("http://127.0.0.1:1")).unwrap();
    let sink = MilkyActionSink::new(client, Arc::new(AtomicBool::new(true)));

    let valid_group = DeliveryTarget::conversation(
        ConversationRef::group(
            IdentityRef::new(
                Platform::parse("milky"),
                IdentityKind::Group,
                IdentityScheme::Native,
                "888001",
                None::<String>,
            )
            .unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    sink.validate_native_target(&valid_group)
        .await
        .expect("合法 Milky 群目标应通过校验");

    let wrong_platform = DeliveryTarget::actor(
        IdentityRef::new(
            Platform::OneBot,
            IdentityKind::User,
            IdentityScheme::Native,
            "200002",
            None::<String>,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(sink.validate_native_target(&wrong_platform).await.is_err());

    let non_numeric = DeliveryTarget::actor(
        IdentityRef::new(
            Platform::parse("milky"),
            IdentityKind::User,
            IdentityScheme::Native,
            "not-a-qq",
            None::<String>,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(sink.validate_native_target(&non_numeric).await.is_err());
}

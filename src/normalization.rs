//! Milky 原生身份标识与事件元数据归一化。

use nuono_app::platform::normalization::{
    BotIdentity, ConversationRef, DateTime, DomainEvent, DomainModelError, EventMetadataPaths,
    IdentityKind, IdentityScheme, Platform, Utc, first_id, identity, missing, non_sentinel,
    nonzero_i64, normalize_with,
};
use nuono_app::platform::{MessageType, UnifiedEvent};

const METADATA_PATHS: EventMetadataPaths = EventMetadataPaths {
    message_id: &[&["message_id"]],
    event_id: &[&["event_id"], &["message_id"], &["id"]],
    occurred_at: &[&["time"], &["timestamp"]],
};

/// 将 Milky `UnifiedEvent` 归一化为领域层 `DomainEvent`。
///
/// # Errors
/// 当机器人平台不是 `milky` 或消息缺少有效发送者/群组 ID 时返回领域模型错误。
pub fn normalize_event(
    bot: &BotIdentity,
    event: &UnifiedEvent,
    received_at: DateTime<Utc>,
) -> Result<DomainEvent, DomainModelError> {
    if !bot.platform().as_str().eq_ignore_ascii_case("milky") {
        return Err(DomainModelError::PlatformMismatch {
            field: "bot.account_id.platform",
        });
    }
    let platform = Platform::parse("milky");
    normalize_with(
        bot,
        event,
        received_at,
        METADATA_PATHS,
        |message| {
            let actor_id = non_sentinel(&message.sender.user_id)
                .or_else(|| first_id(&message.raw, &[&["sender_id"], &["user_id"]]))
                .or_else(|| nonzero_i64(message.user_id).map(|id| id.to_string()))
                .ok_or(missing("actor"))?;
            let actor = identity(
                platform.clone(),
                IdentityKind::User,
                IdentityScheme::Native,
                actor_id,
                None,
            )?;

            let conversation = match message.message_type {
                MessageType::Private => ConversationRef::direct(actor.clone(), None)?,
                MessageType::Group | MessageType::Channel => {
                    let group_id = first_id(&message.raw, &[&["group_id"], &["peer_id"]])
                        .or_else(|| {
                            message
                                .group_id
                                .and_then(nonzero_i64)
                                .map(|id| id.to_string())
                        })
                        .ok_or(missing("conversation"))?;
                    ConversationRef::group(identity(
                        platform.clone(),
                        IdentityKind::Group,
                        IdentityScheme::Native,
                        group_id,
                        None,
                    )?)?
                }
            };
            Ok((actor, conversation))
        },
        |notice| nuono_app::platform::canonical::normalize_native_notice(bot, notice),
    )
}

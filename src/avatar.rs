//! Milky 平台 QQ 用户头像地址解析（由适配器生成公共头像 URL，再交由宿主安全拉取）。

use nuono_app::{media::UserAvatarRequest, platform::normalization::IdentityScheme};
use nuono_error::{NuonoError, Result};

/// 为 Milky 原生数字 QQ 号生成标准 QQ 头像地址。
///
/// # Errors
/// 当请求校验失败或用户 ID 不是合法的无命名空间正整数 QQ 号时返回校验错误。
pub fn user_avatar_source(request: &UserAvatarRequest) -> Result<Option<String>> {
    request.validate()?;
    if !request
        .identity
        .platform()
        .as_str()
        .eq_ignore_ascii_case("milky")
        || !matches!(
            request.identity.scheme(),
            IdentityScheme::Native | IdentityScheme::Numeric
        )
    {
        return Ok(None);
    }
    let raw_id = request.identity.value().as_str();
    if request.identity.namespace().is_some()
        || !raw_id.bytes().all(|byte| byte.is_ascii_digit())
        || raw_id.parse::<u64>().ok().is_none_or(|id| id == 0)
    {
        return Err(NuonoError::Validation(
            "Milky 头像需要无命名空间的原生 QQ 用户 ID".into(),
        ));
    }
    let size = if request.size <= 100 { 100 } else { 640 };
    Ok(Some(format!(
        "https://q1.qlogo.cn/g?b=qq&nk={raw_id}&s={size}"
    )))
}

/// 生成机器人自身 QQ 头像地址（用于后台在线资料展示）。
#[must_use]
pub fn bot_avatar_url(uin: i64) -> Option<String> {
    (uin > 0).then(|| format!("https://q1.qlogo.cn/g?b=qq&nk={uin}&s=100"))
}

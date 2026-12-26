//! Who a request is, as `syncbase serve` decides it:
//!
//! - [`Auth::Jwt`] (`--jwt-secret`): an HS256 token from
//!   `Authorization: Bearer <token>` or `?token=<token>` (WebSockets), checked
//!   as `verifySyncbaseToken` (`packages/runtime/src/auth.ts`) checks it: the
//!   signature, `exp` when present, a non-empty `sub` (the user) and
//!   `workspaceId`, `syncGroups` as strings and `roles` as strings when present.
//!   A request that names another user than the token's is refused.
//! - [`Auth::Dev`] (`--dev-auth`): whoever the request says it is
//!   (`createDevAuthenticator`): `?user=` or `x-user` (percent-encoded), `?groups=` or
//!   `x-groups` (comma-separated; default `user:<id>`), `?workspace=` or
//!   `x-workspace` (default `default`). Never for a reachable deployment.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde_json::Value as Json;
use sha2::Sha256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Auth {
    Dev,
    Jwt { secret: String },
}

/// An authenticated caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User {
    pub user_id: String,
    pub workspace_id: String,
    pub sync_groups: Vec<String>,
    /// The last second in which the token is valid (`exp`); `None`: always.
    pub expires_at: Option<u64>,
}

pub(crate) fn valid_group(group: &str) -> bool {
    !group.is_empty() && !group.contains(',')
}

impl Auth {
    /// The caller of a request with these headers (`header(name)`, lower
    /// case) and query parameters, or `None` (HTTP 401).
    pub fn authenticate<'a>(
        &self,
        header: impl Fn(&str) -> Option<&'a [u8]>,
        query: &[(String, String)],
    ) -> Option<User> {
        let param = |name: &str| {
            query
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        };
        // Whom the request says it is from, if anyone.
        let named = match (param("user"), header("x-user")) {
            (Some(name), _) => Some(name.to_string()),
            (None, Some(name)) => Some(percent_decode(name)?),
            (None, None) => None,
        };
        let header = |name: &str| header(name).and_then(|v| std::str::from_utf8(v).ok());
        match self {
            Auth::Dev => {
                let user_id = named?;
                let sync_groups = match param("groups").or_else(|| header("x-groups")) {
                    Some("") => Vec::new(),
                    Some(g) => g.split(',').map(|s| s.trim().to_string()).collect(),
                    None => vec![format!("user:{user_id}")],
                };
                if !sync_groups.iter().all(|g| valid_group(g)) {
                    return None;
                }
                let workspace_id = param("workspace")
                    .or_else(|| header("x-workspace"))
                    .unwrap_or("default")
                    .to_string();
                Some(User {
                    user_id,
                    workspace_id,
                    sync_groups,
                    expires_at: None,
                })
            }
            Auth::Jwt { secret } => {
                let bearer = header("authorization")
                    .and_then(|h| h.strip_prefix("Bearer "))
                    .map(str::trim)
                    .filter(|t| !t.is_empty());
                let token = bearer.or_else(|| param("token"))?;
                verify_token(token, secret, now_seconds())
                    .filter(|user| named.is_none_or(|name| name == user.user_id))
            }
        }
    }
}

/// UTF-8 in which every byte outside `!` to `~`, and `%`, is written `%XX`; a
/// space may stay. `None` for anything else.
fn percent_decode(text: &[u8]) -> Option<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text;
    while let [b, tail @ ..] = rest {
        rest = tail;
        out.push(match b {
            b'%' => {
                let hex = |i: usize| char::from(*tail.get(i)?).to_digit(16);
                rest = tail.get(2..)?;
                (hex(0)? * 16 + hex(1)?) as u8
            }
            b' '..=b'~' => *b,
            _ => return None,
        });
    }
    String::from_utf8(out).ok()
}

fn now_seconds() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs() as f64)
}

/// `verifySyncbaseToken`: the claims of a valid HS256 token, else `None`.
pub fn verify_token(token: &str, secret: &str, now: f64) -> Option<User> {
    let mut parts = token.split('.');
    let (header, payload, sig) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let header: Json = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).ok()?).ok()?;
    if header.get("alg").and_then(Json::as_str) != Some("HS256") {
        return None;
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(&token.as_bytes()[..token.len() - sig.len() - 1]);
    // Constant time.
    mac.verify_slice(&URL_SAFE_NO_PAD.decode(sig).ok()?).ok()?;

    let claims: Json = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    let text = |k: &str| {
        claims
            .get(k)
            .and_then(Json::as_str)
            .filter(|s| !s.is_empty())
    };
    let strings = |k: &str| -> Option<Vec<String>> {
        claims
            .get(k)?
            .as_array()?
            .iter()
            .map(|g| g.as_str().map(str::to_string))
            .collect()
    };
    let user_id = text("sub")?.to_string();
    let workspace_id = text("workspaceId")?.to_string();
    let sync_groups = strings("syncGroups")?;
    if !sync_groups.iter().all(|g| valid_group(g)) {
        return None;
    }
    let mut expires_at = None;
    if let Some(exp) = claims.get("exp") {
        let exp = exp.as_f64().filter(|e| *e >= now)?;
        expires_at = Some(exp as u64);
    }
    if claims.get("roles").is_some() {
        strings("roles")?;
    }
    Some(User {
        user_id,
        workspace_id,
        sync_groups,
        expires_at,
    })
}

/// `signSyncbaseToken`: an HS256 token of `claims` (a JSON object).
pub fn sign_token(claims: &Json, secret: &str) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
    let input = format!("{header}.{payload}");
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(input.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{input}.{sig}")
}

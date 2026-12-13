//! RocketMQ ACL credential model, HMAC-SHA1 signature verification, and fine-grained
//! Topic/Group (`PUB`/`SUB`/`DENY`) authorization.

use std::collections::BTreeMap;
use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use hmac::{Hmac, Mac};
use rustmq_common::now_millis;
use rustmq_config::RocketMqAclAccountConfig;
use serde::{Deserialize, Serialize};
use sha1::Sha1;

use crate::constants::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX, is_system_topic};
use crate::types::{BrokerError, BrokerResult};

type HmacSha1 = Hmac<Sha1>;

pub const ACL_ACCESS_KEY: &str = "AccessKey";
pub const ACL_SIGNATURE: &str = "Signature";
/// Maximum allowed clock skew for RocketMQ 5.x gRPC `x-mq-date-time` signatures (15 minutes).
pub const GRPC_ACL_MAX_CLOCK_SKEW_SECS: i64 = 900;

/// Persistent RocketMQ ACL credential entry matching `RocketMqAclAccountConfig`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclCredential {
    pub access_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub admin: bool,
    #[serde(default = "default_perm")]
    pub default_topic_perm: String,
    #[serde(default = "default_perm")]
    pub default_group_perm: String,
    #[serde(default)]
    pub topic_perms: BTreeMap<String, String>,
    #[serde(default)]
    pub group_perms: BTreeMap<String, String>,
}

impl fmt::Debug for AclCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AclCredential")
            .field("access_key", &self.access_key)
            .field("secret_key", &"[REDACTED]")
            .field("admin", &self.admin)
            .field("default_topic_perm", &self.default_topic_perm)
            .field("default_group_perm", &self.default_group_perm)
            .field("topic_perms", &self.topic_perms)
            .field("group_perms", &self.group_perms)
            .finish()
    }
}

impl From<&RocketMqAclAccountConfig> for AclCredential {
    fn from(cfg: &RocketMqAclAccountConfig) -> Self {
        Self {
            access_key: cfg.access_key.clone(),
            secret_key: cfg.secret_key.clone(),
            admin: cfg.admin,
            default_topic_perm: cfg.default_topic_perm.clone(),
            default_group_perm: cfg.default_group_perm.clone(),
            topic_perms: cfg.topic_perms.clone(),
            group_perms: cfg.group_perms.clone(),
        }
    }
}

impl AclCredential {
    /// Checks whether this credential permits the requested topic/group PUB/SUB actions.
    pub fn check_permissions(
        &self,
        topic: Option<&str>,
        group: Option<&str>,
        need_pub: bool,
        need_sub: bool,
    ) -> BrokerResult<()> {
        if self.admin || (!need_pub && !need_sub) {
            return Ok(());
        }

        if let Some(t) = topic {
            if t.is_empty() {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' denied: empty topic name",
                    self.access_key
                )));
            }
            if is_system_topic(t) {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' denied: non-admin access to system topic '{t}' is forbidden",
                    self.access_key
                )));
            }
            let perm = if let Some(explicit) = self.topic_perms.get(t).map(String::as_str) {
                explicit
            } else if let Some(g) = t
                .strip_prefix(RETRY_GROUP_TOPIC_PREFIX)
                .or_else(|| t.strip_prefix(DLQ_GROUP_TOPIC_PREFIX))
            {
                if g.is_empty() {
                    return Err(BrokerError::NoPermission(format!(
                        "ACL access_key '{}' denied: malformed retry/DLQ topic '{t}' with empty group",
                        self.access_key
                    )));
                }
                self.group_perms
                    .get(g)
                    .map(String::as_str)
                    .unwrap_or(&self.default_group_perm)
            } else {
                &self.default_topic_perm
            };
            if !perm_allows(perm, need_pub, need_sub) {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' has no permission (perm='{}', need_pub={need_pub}, need_sub={need_sub}) on topic '{t}'",
                    self.access_key, perm
                )));
            }
        }

        if let Some(g) = group {
            if g.is_empty() {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' denied: empty consumer/producer group",
                    self.access_key
                )));
            }
            let perm = self
                .group_perms
                .get(g)
                .map(String::as_str)
                .unwrap_or(&self.default_group_perm);
            if !perm_allows(perm, need_pub, need_sub) {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' has no permission (perm='{}', need_pub={need_pub}, need_sub={need_sub}) on group '{g}'",
                    self.access_key, perm
                )));
            }
        }

        Ok(())
    }
}

/// Evaluates an Apache RocketMQ ACL permission string (`PUB`, `SUB`, `PUB|SUB`, `DENY`).
pub fn perm_allows(perm: &str, need_pub: bool, need_sub: bool) -> bool {
    if !need_pub && !need_sub {
        return true;
    }
    let upper = perm.trim().to_ascii_uppercase();
    if upper.is_empty() || upper == "DENY" || upper == "NONE" {
        return false;
    }
    let tokens: Vec<&str> = upper
        .split(['|', ','])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if tokens.contains(&"DENY") {
        return false;
    }
    let has_pub = tokens.contains(&"PUB");
    let has_sub = tokens.contains(&"SUB");
    (!need_pub || has_pub) && (!need_sub || has_sub)
}

fn default_perm() -> String {
    "PUB|SUB".to_string()
}

/// Computes the RocketMQ `Signature` (`Base64(HMAC-SHA1(secret_key, sorted_ext_values || body))`).
///
/// Matches Apache RocketMQ `AclUtils.combineRequestContent` + `AclSigner.calSignature`:
/// all `extFields` keys except `"Signature"` are sorted lexicographically, their values
/// are concatenated in UTF-8 order, followed by the raw `body` bytes.
pub fn compute_signature(
    secret_key: &str,
    ext_fields: &BTreeMap<String, String>,
    body: &[u8],
) -> String {
    let mut mac =
        HmacSha1::new_from_slice(secret_key.as_bytes()).expect("HMAC accepts keys of any length");
    for (k, v) in ext_fields {
        if k == ACL_SIGNATURE {
            continue;
        }
        mac.update(v.as_bytes());
    }
    if !body.is_empty() {
        mac.update(body);
    }
    let tag = mac.finalize().into_bytes();
    BASE64_STANDARD.encode(tag)
}

/// Verifies a RocketMQ `Signature` in constant time against `secret_key`.
pub fn verify_signature(
    secret_key: &str,
    ext_fields: &BTreeMap<String, String>,
    body: &[u8],
    provided_signature: &str,
) -> BrokerResult<()> {
    let provided_bytes = BASE64_STANDARD
        .decode(provided_signature.trim())
        .map_err(|_| BrokerError::AuthFailed("malformed base64 ACL signature".into()))?;

    let mut mac =
        HmacSha1::new_from_slice(secret_key.as_bytes()).expect("HMAC accepts keys of any length");
    for (k, v) in ext_fields {
        if k == ACL_SIGNATURE {
            continue;
        }
        mac.update(v.as_bytes());
    }
    if !body.is_empty() {
        mac.update(body);
    }
    mac.verify_slice(&provided_bytes)
        .map_err(|_| BrokerError::AuthFailed("invalid RocketMQ ACL signature".into()))
}

/// Computes an Apache RocketMQ 5.x gRPC `authorization` metadata header value:
/// `MQv2-HMAC-SHA1 Credential=<access_key>, SignedHeaders=x-mq-date-time, Signature=<hex>`.
pub fn compute_grpc_v2_authorization(
    access_key: &str,
    secret_key: &str,
    date_time: &str,
) -> String {
    let mut mac =
        HmacSha1::new_from_slice(secret_key.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(date_time.as_bytes());
    let sig_hex = hex::encode(mac.finalize().into_bytes());
    format!("MQv2-HMAC-SHA1 Credential={access_key}, SignedHeaders=x-mq-date-time, Signature={sig_hex}")
}

/// Parses an Apache RocketMQ 5.x `authorization` header into `(access_key, signature_hex)`.
pub fn parse_grpc_v2_authorization(header: &str) -> Option<(String, String)> {
    let rest = header.trim().strip_prefix("MQv2-HMAC-SHA1")?.trim();
    let mut credential: Option<String> = None;
    let mut signature: Option<String> = None;
    for part in rest.split(',') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("Credential=") {
            // Official RocketMQ 5.x Go/C++ SDKs emit `Credential=<ak>/<region>/Rocketmq`,
            // while Java SDK emits `Credential=<ak>`. Extract the first '/'-delimited segment.
            let ak_part = v.trim().split('/').next().unwrap_or("").trim();
            credential = Some(ak_part.to_string());
        } else if let Some(v) = part.strip_prefix("Signature=") {
            signature = Some(v.trim().to_string());
        }
    }
    let ak = credential.filter(|s| !s.is_empty())?;
    let sig = signature.filter(|s| !s.is_empty())?;
    Some((ak, sig))
}

/// Formats the current UTC timestamp in RocketMQ 5.x `x-mq-date-time` format (`YYYYMMDDTHHMMSSZ`).
pub fn format_grpc_v2_utc_now() -> String {
    format_utc_epoch_secs((now_millis() / 1000) as i64)
}

fn format_utc_epoch_secs(epoch_secs: i64) -> String {
    let days = epoch_secs.div_euclid(86_400);
    let secs_of_day = epoch_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

/// Parses RocketMQ 5.x `x-mq-date-time` (`YYYYMMDDTHHMMSSZ` or `YYYY-MM-DDTHH:MM:SS[.fff]Z`)
/// into Unix epoch seconds.
pub fn parse_grpc_v2_utc_secs(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let without_z = s.strip_suffix('Z').or_else(|| s.strip_suffix('z'))?;
    let base = without_z.split('.').next()?;
    let (year, month, day, hour, minute, second): (i64, u32, u32, u32, u32, u32) =
        if base.len() == 15 && base.as_bytes()[8] == b'T' {
            (
                base.get(0..4)?.parse().ok()?,
                base.get(4..6)?.parse().ok()?,
                base.get(6..8)?.parse().ok()?,
                base.get(9..11)?.parse().ok()?,
                base.get(11..13)?.parse().ok()?,
                base.get(13..15)?.parse().ok()?,
            )
        } else if base.len() == 19
            && base.as_bytes()[4] == b'-'
            && base.as_bytes()[7] == b'-'
            && base.as_bytes()[10] == b'T'
            && base.as_bytes()[13] == b':'
            && base.as_bytes()[16] == b':'
        {
            (
                base.get(0..4)?.parse().ok()?,
                base.get(5..7)?.parse().ok()?,
                base.get(8..10)?.parse().ok()?,
                base.get(11..13)?.parse().ok()?,
                base.get(14..16)?.parse().ok()?,
                base.get(17..19)?.parse().ok()?,
            )
        } else {
            return None;
        };

    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    if day > max_day {
        return None;
    }

    // Howard Hinnant's days_from_civil algorithm.
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    days.checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))
}

/// Verifies a RocketMQ 5.x gRPC `MQv2-HMAC-SHA1` hex signature over `x-mq-date-time` in constant
/// time and enforces the replay/clock-skew window (`GRPC_ACL_MAX_CLOCK_SKEW_SECS`).
pub fn verify_grpc_v2_signature(
    secret_key: &str,
    date_time: &str,
    provided_sig_hex: &str,
) -> BrokerResult<()> {
    let ts_secs = parse_grpc_v2_utc_secs(date_time).ok_or_else(|| {
        BrokerError::AuthFailed(format!(
            "invalid or missing x-mq-date-time UTC header '{date_time}'"
        ))
    })?;
    let now_secs = (now_millis() / 1000) as i64;
    if (now_secs - ts_secs).abs() > GRPC_ACL_MAX_CLOCK_SKEW_SECS {
        return Err(BrokerError::AuthFailed(format!(
            "expired or skewed x-mq-date-time header '{date_time}'"
        )));
    }
    verify_grpc_v2_signature_for_session(secret_key, date_time, provided_sig_hex)
}

/// Verifies the `MQv2-HMAC-SHA1` signature against live `secret_key` without re-checking wall-clock
/// expiry (used for ongoing permission/key-rotation checks on an already-authenticated Telemetry stream).
pub fn verify_grpc_v2_signature_for_session(
    secret_key: &str,
    date_time: &str,
    provided_sig_hex: &str,
) -> BrokerResult<()> {
    if date_time.trim().is_empty() {
        return Err(BrokerError::AuthFailed("missing x-mq-date-time header".into()));
    }
    let provided_bytes = hex::decode(provided_sig_hex.trim())
        .map_err(|_| BrokerError::AuthFailed("malformed hex gRPC ACL signature".into()))?;
    let mut mac =
        HmacSha1::new_from_slice(secret_key.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(date_time.as_bytes());
    mac.verify_slice(&provided_bytes)
        .map_err(|_| BrokerError::AuthFailed("invalid RocketMQ 5.x gRPC ACL signature".into()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{
        ACL_ACCESS_KEY, ACL_SIGNATURE, AclCredential, compute_signature, perm_allows,
        verify_signature,
    };

    #[test]
    fn hmac_sha1_signature_roundtrip_and_tamper_detection() {
        let mut fields = BTreeMap::new();
        fields.insert(ACL_ACCESS_KEY.into(), "rocketmq2".into());
        fields.insert("topic".into(), "orders".into());
        fields.insert("producerGroup".into(), "pg-1".into());

        let sig = compute_signature("12345678", &fields, b"payload-bytes");
        fields.insert(ACL_SIGNATURE.into(), sig.clone());

        verify_signature("12345678", &fields, b"payload-bytes", &sig).unwrap();
        assert!(verify_signature("wrong-secret", &fields, b"payload-bytes", &sig).is_err());
        assert!(verify_signature("12345678", &fields, b"tampered", &sig).is_err());
    }

    #[test]
    fn fine_grained_topic_and_group_permissions_enforced() {
        assert!(perm_allows("PUB|SUB", true, true));
        assert!(perm_allows("PUB", true, false));
        assert!(!perm_allows("PUB", false, true));
        assert!(perm_allows("SUB", false, true));
        assert!(!perm_allows("SUB", true, false));
        assert!(!perm_allows("DENY", true, false));
        assert!(!perm_allows("DENY", false, true));
        assert!(perm_allows("DENY", false, false));

        let mut topic_perms = BTreeMap::new();
        topic_perms.insert("pub-only".into(), "PUB".into());
        topic_perms.insert("blocked".into(), "DENY".into());
        let mut group_perms = BTreeMap::new();
        group_perms.insert("sub-grp".into(), "SUB".into());
        group_perms.insert("denied-grp".into(), "DENY".into());

        let cred = AclCredential {
            access_key: "ak".into(),
            secret_key: "sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "DENY".into(),
            topic_perms,
            group_perms,
        };

        cred.check_permissions(Some("pub-only"), None, true, false)
            .unwrap();
        assert!(
            cred.check_permissions(Some("pub-only"), None, false, true)
                .is_err()
        );
        assert!(
            cred.check_permissions(Some("blocked"), None, true, false)
                .is_err()
        );
        assert!(
            cred.check_permissions(Some("unlisted"), None, true, false)
                .is_err()
        );
        cred.check_permissions(None, Some("sub-grp"), false, true)
            .unwrap();
        assert!(
            cred.check_permissions(None, Some("denied-grp"), false, true)
                .is_err()
        );
        // Empty topic/group strings must fail closed rather than silently bypassing ACL checks.
        assert!(
            cred.check_permissions(Some(""), None, true, false).is_err(),
            "empty topic must fail closed"
        );
        assert!(
            cred.check_permissions(None, Some(""), false, true).is_err(),
            "empty group must fail closed"
        );

        // %RETRY% / %DLQ% topics fall back to default_group_perm (not default_topic_perm).
        let push_cred = AclCredential {
            access_key: "push-ak".into(),
            secret_key: "push-sk".into(),
            admin: false,
            default_topic_perm: "DENY".into(),
            default_group_perm: "SUB".into(),
            topic_perms: BTreeMap::from([("orders".into(), "SUB".into())]),
            group_perms: BTreeMap::new(),
        };
        assert!(
            push_cred
                .check_permissions(Some("%RETRY%cg-orders"), None, false, true)
                .is_ok(),
            "%RETRY% topic must fall back to default_group_perm='SUB'"
        );
        let reverse_cred = AclCredential {
            access_key: "rev-ak".into(),
            secret_key: "rev-sk".into(),
            admin: false,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        };
        assert!(
            reverse_cred
                .check_permissions(Some("%DLQ%victim"), None, false, true)
                .is_err(),
            "%DLQ% topic must fall back to default_group_perm='DENY', not default_topic_perm"
        );

        // Official Go/C++ gRPC Credential=<ak>/<region>/Rocketmq parses the bare access key.
        let go_hdr = "MQv2-HMAC-SHA1 Credential=my-ak//Rocketmq, SignedHeaders=x-mq-date-time, Signature=deadbeef";
        assert_eq!(
            super::parse_grpc_v2_authorization(go_hdr),
            Some(("my-ak".into(), "deadbeef".into()))
        );
        let cpp_hdr = "MQv2-HMAC-SHA1 Credential=cpp-ak/cn-hangzhou/Rocketmq, SignedHeaders=x-mq-date-time, Signature=cafebabe";
        assert_eq!(
            super::parse_grpc_v2_authorization(cpp_hdr),
            Some(("cpp-ak".into(), "cafebabe".into()))
        );

        // Non-admin must NEVER be allowed PUB/SUB on internal system topics even with default PUB|SUB.
        let default_open = AclCredential {
            access_key: "bob".into(),
            secret_key: "bob-sk".into(),
            admin: false,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "PUB|SUB".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        };
        for sys in [
            crate::constants::SCHEDULE_TOPIC,
            crate::constants::RMQ_SYS_TIMER_TOPIC,
            crate::constants::RMQ_SYS_TRANS_HALF_TOPIC,
            crate::constants::RMQ_SYS_TRANS_OP_HALF_TOPIC,
            crate::constants::AUTO_CREATE_TOPIC_KEY_TOPIC,
        ] {
            assert!(
                default_open.check_permissions(Some(sys), None, false, true).is_err(),
                "non-admin must be denied SUB on system topic {sys}"
            );
            assert!(
                default_open.check_permissions(Some(sys), None, true, false).is_err(),
                "non-admin must be denied PUB on system topic {sys}"
            );
        }

        // Stale or malformed x-mq-date-time timestamps must fail replay validation.
        let stale_dt = "20200101T000000Z";
        let stale_hdr = super::compute_grpc_v2_authorization("ak", "sk", stale_dt);
        let (_, stale_sig) = super::parse_grpc_v2_authorization(&stale_hdr).unwrap();
        assert!(
            super::verify_grpc_v2_signature("sk", stale_dt, &stale_sig).is_err(),
            "stale x-mq-date-time must be rejected against replay"
        );
        let bad_dt = "not-a-timestamp";
        let bad_hdr = super::compute_grpc_v2_authorization("ak", "sk", bad_dt);
        let (_, bad_sig) = super::parse_grpc_v2_authorization(&bad_hdr).unwrap();
        assert!(
            super::verify_grpc_v2_signature("sk", bad_dt, &bad_sig).is_err(),
            "malformed x-mq-date-time must be rejected"
        );
    }

    #[test]
    fn acl_defaults_compound_deny_sig_skip_and_grpc_v2_timestamps() {
        // Compound DENY and empty/NONE permission strings must deny access.
        assert!(!perm_allows("PUB|DENY", true, false));
        assert!(!perm_allows("SUB,DENY", false, true));
        assert!(!perm_allows("NONE", true, false));
        assert!(!perm_allows("  ", false, true));
        assert!(perm_allows("pub, sub", true, true));

        // JSON deserialization without default_*_perm invokes default_perm() -> "PUB|SUB".
        let cred: AclCredential =
            serde_json::from_str(r#"{"access_key":"k1","secret_key":"s1"}"#).unwrap();
        assert_eq!(cred.default_topic_perm, "PUB|SUB");
        assert_eq!(cred.default_group_perm, "PUB|SUB");
        assert!(!cred.admin);

        // From<&RocketMqAclAccountConfig> preserves all fields.
        let cfg = rustmq_config::RocketMqAclAccountConfig {
            access_key: "cfg-ak".into(),
            secret_key: "cfg-sk".into(),
            admin: true,
            default_topic_perm: "PUB".into(),
            default_group_perm: "SUB".into(),
            topic_perms: BTreeMap::from([("t1".into(), "DENY".into())]),
            group_perms: BTreeMap::from([("g1".into(), "PUB|SUB".into())]),
        };
        let from_cfg = AclCredential::from(&cfg);
        assert_eq!(from_cfg.access_key, "cfg-ak");
        assert!(from_cfg.admin);
        assert_eq!(from_cfg.topic_perms.get("t1").map(String::as_str), Some("DENY"));

        // compute_signature ignores an already-present Signature field and produces identical output.
        let mut fields = BTreeMap::new();
        fields.insert(ACL_ACCESS_KEY.into(), "ak".into());
        fields.insert("topic".into(), "orders".into());
        let sig1 = compute_signature("sk", &fields, b"");
        fields.insert(ACL_SIGNATURE.into(), "pre-existing".into());
        let sig2 = compute_signature("sk", &fields, b"");
        assert_eq!(sig1, sig2);

        // Malformed base64 signature fails verify_signature cleanly.
        assert!(verify_signature("sk", &fields, b"", "!!!not-base64!!!").is_err());

        // parse_grpc_v2_authorization malformed headers return None.
        assert!(super::parse_grpc_v2_authorization("Basic abc").is_none());
        assert!(super::parse_grpc_v2_authorization("MQv2-HMAC-SHA1 Credential=ak").is_none());
        assert!(super::parse_grpc_v2_authorization("MQv2-HMAC-SHA1 Signature=aa").is_none());
        assert!(
            super::parse_grpc_v2_authorization("MQv2-HMAC-SHA1 Credential=, Signature=aa").is_none()
        );

        // parse_grpc_v2_utc_secs supports both compact and ISO-8601 extended formats, leap years,
        // 30-day months, fractional seconds, and rejects out-of-range dates/times.
        let compact = super::parse_grpc_v2_utc_secs("20240229T123045Z").unwrap();
        let extended = super::parse_grpc_v2_utc_secs("2024-02-29T12:30:45.789z").unwrap();
        assert_eq!(compact, extended);
        assert_eq!(super::format_utc_epoch_secs(compact), "20240229T123045Z");
        // Century leap-year rules: 2000 is leap, 1900 and 2025 are not.
        assert!(super::parse_grpc_v2_utc_secs("2000-02-29T00:00:00Z").is_some());
        assert!(super::parse_grpc_v2_utc_secs("1900-02-29T00:00:00Z").is_none());
        assert!(super::parse_grpc_v2_utc_secs("2025-02-29T00:00:00Z").is_none());
        assert!(super::parse_grpc_v2_utc_secs("2025-02-28T23:59:59Z").is_some());
        // 30-day month bounds.
        assert!(super::parse_grpc_v2_utc_secs("2025-04-30T00:00:00Z").is_some());
        assert!(super::parse_grpc_v2_utc_secs("2025-04-31T00:00:00Z").is_none());
        // Out-of-range month/day/hour/minute/second and bad format.
        for invalid in [
            "2025-00-10T00:00:00Z",
            "2025-13-10T00:00:00Z",
            "2025-01-00T00:00:00Z",
            "2025-01-32T00:00:00Z",
            "2025-01-10T24:00:00Z",
            "2025-01-10T00:60:00Z",
            "2025-01-10T00:00:60Z",
            "2025-01-10 00:00:00Z",
            "20250110T000000",
        ] {
            assert!(
                super::parse_grpc_v2_utc_secs(invalid).is_none(),
                "expected None for '{invalid}'"
            );
        }

        // Live UTC now roundtrip + verify_grpc_v2_signature_for_session edge cases.
        let now_dt = super::format_grpc_v2_utc_now();
        let auth = super::compute_grpc_v2_authorization("ak", "secret", &now_dt);
        let (ak, sig_hex) = super::parse_grpc_v2_authorization(&auth).unwrap();
        assert_eq!(ak, "ak");
        super::verify_grpc_v2_signature("secret", &now_dt, &sig_hex).unwrap();
        assert!(super::verify_grpc_v2_signature_for_session("secret", "   ", &sig_hex).is_err());
        assert!(super::verify_grpc_v2_signature_for_session("secret", &now_dt, "zz").is_err());
        assert!(
            super::verify_grpc_v2_signature_for_session("wrong-secret", &now_dt, &sig_hex).is_err()
        );
    }

    #[test]
    fn bare_retry_dlq_prefixes_fail_closed_and_debug_redacts_secret_key() {
        let cred = AclCredential {
            access_key: "scoped-ak".into(),
            secret_key: "super-sensitive-secret-123".into(),
            admin: false,
            default_topic_perm: "PUB|SUB".into(),
            default_group_perm: "DENY".into(),
            topic_perms: BTreeMap::new(),
            group_perms: BTreeMap::new(),
        };
        assert!(
            cred.check_permissions(Some("%RETRY%"), None, false, true).is_err(),
            "bare %RETRY% must fail-closed instead of falling back to default_topic_perm"
        );
        assert!(
            cred.check_permissions(Some("%DLQ%"), None, true, false).is_err(),
            "bare %DLQ% must fail-closed instead of falling back to default_topic_perm"
        );
        let debug_str = format!("{cred:?}");
        assert!(
            !debug_str.contains("super-sensitive-secret-123"),
            "AclCredential Debug output must redact secret_key: {debug_str}"
        );
        assert!(debug_str.contains("[REDACTED]"));
    }
}

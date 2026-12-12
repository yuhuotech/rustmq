//! RocketMQ ACL credential model, HMAC-SHA1 signature verification, and fine-grained
//! Topic/Group (`PUB`/`SUB`/`DENY`) authorization.

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use hmac::{Hmac, Mac};
use rustmq_config::RocketMqAclAccountConfig;
use serde::{Deserialize, Serialize};
use sha1::Sha1;

use crate::types::{BrokerError, BrokerResult};

type HmacSha1 = Hmac<Sha1>;

pub const ACL_ACCESS_KEY: &str = "AccessKey";
pub const ACL_SIGNATURE: &str = "Signature";

/// Persistent RocketMQ ACL credential entry matching `RocketMqAclAccountConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

        if let Some(t) = topic
            && !t.is_empty()
        {
            let perm = self
                .topic_perms
                .get(t)
                .map(String::as_str)
                .unwrap_or(&self.default_topic_perm);
            if !perm_allows(perm, need_pub, need_sub) {
                return Err(BrokerError::NoPermission(format!(
                    "ACL access_key '{}' has no permission (perm='{}', need_pub={need_pub}, need_sub={need_sub}) on topic '{t}'",
                    self.access_key, perm
                )));
            }
        }

        if let Some(g) = group
            && !g.is_empty()
        {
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
    }
}

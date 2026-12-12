use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use rustmq_config::JwtAuthConfig;
use serde_json::Value as JsonValue;
use sha2::Sha256;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

pub const RABBIT_HASH_ALGO: &str = "rabbit_password_hashing_sha256";

/// Pure-Rust SHA-256 implementation (FIPS 180-4, zero unsafe code).
pub fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 64];
    for chunk in padded.as_chunks::<64>().0 {
        for (i, word) in w.iter_mut().take(16).enumerate() {
            let o = i * 4;
            *word = u32::from_be_bytes([chunk[o], chunk[o + 1], chunk[o + 2], chunk[o + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Hash a password using RabbitMQ's salted SHA-256 scheme: `hex(salt[4] || sha256(salt || password))`.
pub fn hash_password(password: &str) -> String {
    let uuid = Uuid::new_v4();
    let salt = &uuid.as_bytes()[..4];
    hash_password_with_salt(salt, password)
}

fn hash_password_with_salt(salt: &[u8], password: &str) -> String {
    let mut input = Vec::with_capacity(salt.len() + password.len());
    input.extend_from_slice(salt);
    input.extend_from_slice(password.as_bytes());
    let digest = sha256(&input);
    let mut combined = Vec::with_capacity(salt.len() + digest.len());
    combined.extend_from_slice(salt);
    combined.extend_from_slice(&digest);
    encode_hex(&combined)
}

/// Verify a plaintext password against a stored salted SHA-256 hash using constant-time comparison.
pub fn verify_password(password: &str, stored_hash: &str) -> bool {
    let Some(raw) = decode_hex(stored_hash) else {
        return false;
    };
    if raw.len() != 36 {
        return false;
    }
    let salt = &raw[..4];
    let expected = &raw[4..];
    let mut input = Vec::with_capacity(4 + password.len());
    input.extend_from_slice(salt);
    input.extend_from_slice(password.as_bytes());
    let actual = sha256(&input);
    constant_time_eq(expected, &actual)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

const MAX_REGEX_LEN: usize = 4096;
const MAX_REGEX_DEPTH: usize = 64;

/// Regex matcher for RabbitMQ permissions (`configure`/`write`/`read`) and policy patterns.
///
/// Supports `^`, `$`, `.`, `*`, `+`, `?`, lazy quantifiers, `|`, `(...)`, `[abc]`/`[^a-z]`/`[\d\w\s]`,
/// `\d`, `\w`, `\s`, and backslash escapes, following unanchored search semantics (matching Erlang `re:run`).
pub fn regex_is_match(pattern: &str, text: &str) -> bool {
    if pattern.is_empty() {
        return false;
    }
    if pattern == ".*" {
        return true;
    }
    if pattern == "^$" {
        return text.is_empty();
    }

    let Ok(expr) = parse_regex(pattern) else {
        return false;
    };
    let chars: Vec<char> = text.chars().collect();
    let mut memo = std::collections::HashMap::new();
    for start in 0..=chars.len() {
        if !match_expr(&expr, &chars, start, &mut memo).is_empty() {
            return true;
        }
    }
    false
}

/// Anchored full-string regex matcher used for OAuth2/JWT vhost and resource scope patterns.
pub fn regex_is_full_match(pattern: &str, text: &str) -> bool {
    if pattern.is_empty() {
        return false;
    }
    if pattern == ".*" {
        return true;
    }
    if pattern == "^$" {
        return text.is_empty();
    }

    let Ok(expr) = parse_regex(pattern) else {
        return false;
    };
    let chars: Vec<char> = text.chars().collect();
    let mut memo = std::collections::HashMap::new();
    match_expr(&expr, &chars, 0, &mut memo).contains(&chars.len())
}

#[derive(Debug, Clone)]
enum RegexExpr {
    Alt(Vec<RegexExpr>),
    Seq(Vec<RegexExpr>),
    Repeat {
        inner: Box<RegexExpr>,
        min: usize,
        max: Option<usize>,
    },
    Atom(Atom),
}

#[derive(Debug, Clone)]
enum Atom {
    Literal(char),
    Any,
    StartAnchor,
    EndAnchor,
    Digit,
    Word,
    Space,
    Class { negated: bool, items: Vec<ClassItem> },
}

#[derive(Debug, Clone)]
enum ClassItem {
    Single(char),
    Range(char, char),
    Digit,
    Word,
    Space,
}

fn parse_regex(pattern: &str) -> Result<RegexExpr, ()> {
    if pattern.len() > MAX_REGEX_LEN {
        return Err(());
    }
    let chars: Vec<char> = pattern.chars().collect();
    let mut pos = 0;
    let expr = parse_alt(&chars, &mut pos, 0)?;
    if pos != chars.len() {
        return Err(());
    }
    Ok(expr)
}

fn parse_alt(chars: &[char], pos: &mut usize, depth: usize) -> Result<RegexExpr, ()> {
    if depth > MAX_REGEX_DEPTH {
        return Err(());
    }
    let mut branches = vec![parse_seq(chars, pos, depth)?];
    while *pos < chars.len() && chars[*pos] == '|' {
        *pos += 1;
        branches.push(parse_seq(chars, pos, depth)?);
    }
    if branches.len() == 1 {
        Ok(branches.remove(0))
    } else {
        Ok(RegexExpr::Alt(branches))
    }
}

fn parse_seq(chars: &[char], pos: &mut usize, depth: usize) -> Result<RegexExpr, ()> {
    let mut items = Vec::new();
    while *pos < chars.len() {
        let ch = chars[*pos];
        if ch == '|' || ch == ')' {
            break;
        }
        let mut atom = parse_atom(chars, pos, depth)?;
        if *pos < chars.len() {
            match chars[*pos] {
                '*' => {
                    *pos += 1;
                    if *pos < chars.len() && chars[*pos] == '?' {
                        *pos += 1;
                    }
                    atom = RegexExpr::Repeat {
                        inner: Box::new(atom),
                        min: 0,
                        max: None,
                    };
                }
                '+' => {
                    *pos += 1;
                    if *pos < chars.len() && chars[*pos] == '?' {
                        *pos += 1;
                    }
                    atom = RegexExpr::Repeat {
                        inner: Box::new(atom),
                        min: 1,
                        max: None,
                    };
                }
                '?' => {
                    *pos += 1;
                    if *pos < chars.len() && chars[*pos] == '?' {
                        *pos += 1;
                    }
                    atom = RegexExpr::Repeat {
                        inner: Box::new(atom),
                        min: 0,
                        max: Some(1),
                    };
                }
                _ => {}
            }
        }
        items.push(atom);
    }
    if items.len() == 1 {
        Ok(items.remove(0))
    } else {
        Ok(RegexExpr::Seq(items))
    }
}

fn parse_atom(chars: &[char], pos: &mut usize, depth: usize) -> Result<RegexExpr, ()> {
    let ch = chars[*pos];
    *pos += 1;
    match ch {
        '.' => Ok(RegexExpr::Atom(Atom::Any)),
        '^' => Ok(RegexExpr::Atom(Atom::StartAnchor)),
        '$' => Ok(RegexExpr::Atom(Atom::EndAnchor)),
        '\\' => {
            if *pos >= chars.len() {
                return Err(());
            }
            let esc = chars[*pos];
            *pos += 1;
            match esc {
                'd' => Ok(RegexExpr::Atom(Atom::Digit)),
                'w' => Ok(RegexExpr::Atom(Atom::Word)),
                's' => Ok(RegexExpr::Atom(Atom::Space)),
                other => Ok(RegexExpr::Atom(Atom::Literal(other))),
            }
        }
        '(' => {
            if depth + 1 > MAX_REGEX_DEPTH {
                return Err(());
            }
            // Skip optional non-capturing prefix `(?:`
            if *pos + 1 < chars.len() && chars[*pos] == '?' && chars[*pos + 1] == ':' {
                *pos += 2;
            }
            let inner = parse_alt(chars, pos, depth + 1)?;
            if *pos >= chars.len() || chars[*pos] != ')' {
                return Err(());
            }
            *pos += 1;
            Ok(inner)
        }
        '[' => parse_class(chars, pos),
        other => Ok(RegexExpr::Atom(Atom::Literal(other))),
    }
}

fn parse_class(chars: &[char], pos: &mut usize) -> Result<RegexExpr, ()> {
    let negated = if *pos < chars.len() && chars[*pos] == '^' {
        *pos += 1;
        true
    } else {
        false
    };
    let mut items = Vec::new();
    while *pos < chars.len() && chars[*pos] != ']' {
        if chars[*pos] == '\\' {
            *pos += 1;
            if *pos >= chars.len() {
                return Err(());
            }
            let esc = chars[*pos];
            *pos += 1;
            match esc {
                'd' => {
                    items.push(ClassItem::Digit);
                    continue;
                }
                'w' => {
                    items.push(ClassItem::Word);
                    continue;
                }
                's' => {
                    items.push(ClassItem::Space);
                    continue;
                }
                c1 => {
                    if *pos + 1 < chars.len() && chars[*pos] == '-' && chars[*pos + 1] != ']' {
                        *pos += 1;
                        let c2 = parse_class_char(chars, pos)?;
                        items.push(ClassItem::Range(c1, c2));
                    } else {
                        items.push(ClassItem::Single(c1));
                    }
                    continue;
                }
            }
        }
        let c1 = chars[*pos];
        *pos += 1;
        if *pos + 1 < chars.len() && chars[*pos] == '-' && chars[*pos + 1] != ']' {
            *pos += 1;
            let c2 = parse_class_char(chars, pos)?;
            items.push(ClassItem::Range(c1, c2));
        } else {
            items.push(ClassItem::Single(c1));
        }
    }
    if *pos >= chars.len() || chars[*pos] != ']' {
        return Err(());
    }
    *pos += 1;
    Ok(RegexExpr::Atom(Atom::Class { negated, items }))
}

fn parse_class_char(chars: &[char], pos: &mut usize) -> Result<char, ()> {
    if *pos >= chars.len() {
        return Err(());
    }
    if chars[*pos] == '\\' {
        *pos += 1;
        if *pos >= chars.len() {
            return Err(());
        }
    }
    let c = chars[*pos];
    *pos += 1;
    Ok(c)
}

fn match_expr(
    expr: &RegexExpr,
    chars: &[char],
    pos: usize,
    memo: &mut std::collections::HashMap<(usize, usize), Vec<usize>>,
) -> Vec<usize> {
    let key = (std::ptr::from_ref(expr).addr(), pos);
    if let Some(cached) = memo.get(&key) {
        return cached.clone();
    }

    let result = match expr {
        RegexExpr::Atom(atom) => match atom {
            Atom::StartAnchor => {
                if pos == 0 {
                    vec![pos]
                } else {
                    Vec::new()
                }
            }
            Atom::EndAnchor => {
                if pos == chars.len() {
                    vec![pos]
                } else {
                    Vec::new()
                }
            }
            _ => {
                if pos >= chars.len() {
                    Vec::new()
                } else {
                    let c = chars[pos];
                    let ok = match atom {
                        Atom::Any => c != '\n',
                        Atom::Literal(expected) => c == *expected,
                        Atom::Digit => c.is_ascii_digit(),
                        Atom::Word => c.is_ascii_alphanumeric() || c == '_',
                        Atom::Space => c.is_whitespace(),
                        Atom::Class { negated, items } => {
                            let matched = items.iter().any(|item| match item {
                                ClassItem::Single(x) => c == *x,
                                ClassItem::Range(lo, hi) => c >= *lo && c <= *hi,
                                ClassItem::Digit => c.is_ascii_digit(),
                                ClassItem::Word => c.is_ascii_alphanumeric() || c == '_',
                                ClassItem::Space => c.is_whitespace(),
                            });
                            if *negated { !matched } else { matched }
                        }
                        Atom::StartAnchor | Atom::EndAnchor => unreachable!(),
                    };
                    if ok { vec![pos + 1] } else { Vec::new() }
                }
            }
        },
        RegexExpr::Seq(seq) => {
            let mut positions = vec![pos];
            for item in seq {
                let mut next = Vec::new();
                for p in positions {
                    for np in match_expr(item, chars, p, memo) {
                        if !next.contains(&np) {
                            next.push(np);
                        }
                    }
                }
                positions = next;
                if positions.is_empty() {
                    break;
                }
            }
            positions
        }
        RegexExpr::Alt(branches) => {
            let mut out = Vec::new();
            for b in branches {
                for np in match_expr(b, chars, pos, memo) {
                    if !out.contains(&np) {
                        out.push(np);
                    }
                }
            }
            out
        }
        RegexExpr::Repeat { inner, min, max } => {
            let mut results = Vec::new();
            let mut frontier = vec![pos];
            let mut count = 0usize;
            if *min == 0 {
                results.push(pos);
            }
            loop {
                if let Some(m) = max
                    && count >= *m
                {
                    break;
                }
                let mut next = Vec::new();
                let mut zero_len_hit = false;
                for &p in &frontier {
                    for np in match_expr(inner, chars, p, memo) {
                        if np == p {
                            zero_len_hit = true;
                            if count + 1 >= *min && !results.contains(&p) {
                                results.push(p);
                            }
                        } else if !next.contains(&np) {
                            next.push(np);
                        }
                    }
                }
                if next.is_empty() {
                    let _ = zero_len_hit;
                    break;
                }
                count += 1;
                if count >= *min {
                    for &np in &next {
                        if !results.contains(&np) {
                            results.push(np);
                        }
                    }
                }
                frontier = next;
            }
            results
        }
    };

    memo.insert(key, result.clone());
    result
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JwtPermAction {
    Configure,
    Write,
    Read,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JwtPermissionGrant {
    pub vhost_pattern: String,
    pub resource_regex: String,
    pub configure: bool,
    pub write: bool,
    pub read: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedJwt {
    pub subject: String,
    pub exp: u64,
    pub issuer: Option<String>,
    pub grants: Vec<JwtPermissionGrant>,
    pub tags: Vec<String>,
}

/// Returns true if `secret` has a 3-segment dot-separated JWT shape (`header.payload.signature`).
pub fn is_jwt_token(secret: &str) -> bool {
    let mut parts = secret.split('.');
    let (Some(a), Some(b), Some(c), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    !a.is_empty() && !b.is_empty() && !c.is_empty()
}

/// Sign a JSON claims object as an HS256 JWT (standard RFC 7519 compact serialization).
pub fn sign_hs256_jwt(secret: &str, claims: &JsonValue) -> String {
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload_bytes = serde_json::to_vec(claims).unwrap_or_default();
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_bytes);
    let signing_input = format!("{header_b64}.{payload_b64}");

    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
    mac.update(signing_input.as_bytes());
    let sig = mac.finalize().into_bytes();
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig);
    format!("{signing_input}.{sig_b64}")
}

/// Verify an HS256 JWT token against `JwtAuthConfig`, checking signature, `exp`, optional `iss`,
/// and extracting RabbitMQ OAuth2 permission grants from `scope` / `scp` claims.
pub fn verify_hs256_jwt(token: &str, cfg: &JwtAuthConfig, now_secs: u64) -> Option<VerifiedJwt> {
    if !cfg.enabled || cfg.hs256_secret.is_empty() {
        return None;
    }
    let mut parts = token.split('.');
    let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };

    let header_raw = URL_SAFE_NO_PAD.decode(header_b64).ok()?;
    let header_json: JsonValue = serde_json::from_slice(&header_raw).ok()?;
    if header_json.get("alg").and_then(JsonValue::as_str) != Some("HS256") {
        return None;
    }

    let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).ok()?;
    let signing_input = format!("{header_b64}.{payload_b64}");
    let mut mac = HmacSha256::new_from_slice(cfg.hs256_secret.as_bytes()).ok()?;
    mac.update(signing_input.as_bytes());
    if mac.verify_slice(&sig_bytes).is_err() {
        return None;
    }

    let payload_raw = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    let payload_json: JsonValue = serde_json::from_slice(&payload_raw).ok()?;

    // Enforce exp (required) and optional nbf per RFC 7519 NumericDate (integer or finite float).
    let exp = parse_jwt_numeric_date_floor(payload_json.get("exp")?)?;
    if now_secs >= exp {
        return None;
    }
    if let Some(nbf_val) = payload_json.get("nbf") {
        let nbf = parse_jwt_numeric_date_ceil(nbf_val)?;
        if now_secs < nbf {
            return None;
        }
    }

    let issuer = payload_json
        .get("iss")
        .and_then(JsonValue::as_str)
        .map(ToOwned::to_owned);
    if let Some(expected_iss) = cfg.expected_issuer.as_deref().filter(|s| !s.is_empty())
        && issuer.as_deref() != Some(expected_iss)
    {
        return None;
    }

    let subject = payload_json
        .get("sub")
        .and_then(JsonValue::as_str)
        .or_else(|| payload_json.get("client_id").and_then(JsonValue::as_str))
        .unwrap_or("")
        .to_owned();

    let scope_tokens = extract_scope_tokens(&payload_json);
    let (grants, tags) = parse_rabbitmq_scopes(&scope_tokens, &cfg.resource_server_id);

    Some(VerifiedJwt {
        subject,
        exp,
        issuer,
        grants,
        tags,
    })
}

pub fn jwt_has_vhost_access(jwt: &VerifiedJwt, vhost: &str) -> bool {
    jwt.grants.iter().any(|g| vhost_matches(&g.vhost_pattern, vhost))
}

pub fn jwt_has_permission(
    jwt: &VerifiedJwt,
    vhost: &str,
    resource: &str,
    action: JwtPermAction,
) -> bool {
    jwt.grants.iter().any(|g| {
        let action_ok = match action {
            JwtPermAction::Configure => g.configure,
            JwtPermAction::Write => g.write,
            JwtPermAction::Read => g.read,
        };
        action_ok
            && vhost_matches(&g.vhost_pattern, vhost)
            && resource_matches(&g.resource_regex, resource)
    })
}

fn vhost_matches(pattern: &str, vhost: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    pattern == vhost || regex_is_full_match(pattern, vhost)
}

fn resource_matches(pattern: &str, resource: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    pattern == resource || regex_is_full_match(pattern, resource)
}

fn parse_jwt_numeric_date_floor(val: &JsonValue) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        return Some(u);
    }
    if let Some(f) = val.as_f64()
        && f.is_finite()
        && f >= 0.0
    {
        let floored = f.floor();
        if floored <= (u64::MAX as f64) {
            return Some(floored as u64);
        }
    }
    None
}

fn parse_jwt_numeric_date_ceil(val: &JsonValue) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        return Some(u);
    }
    if let Some(f) = val.as_f64()
        && f.is_finite()
        && f >= 0.0
    {
        let ceiled = f.ceil();
        if ceiled <= (u64::MAX as f64) {
            return Some(ceiled as u64);
        }
    }
    None
}

fn extract_scope_tokens(payload: &JsonValue) -> Vec<String> {
    let mut tokens = Vec::new();
    for key in ["scope", "scp"] {
        match payload.get(key) {
            Some(JsonValue::String(s)) => {
                tokens.extend(s.split_whitespace().map(ToOwned::to_owned));
            }
            Some(JsonValue::Array(arr)) => {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        tokens.extend(s.split_whitespace().map(ToOwned::to_owned));
                    }
                }
            }
            _ => {}
        }
    }
    tokens
}

fn parse_rabbitmq_scopes(
    scopes: &[String],
    resource_server_id: &str,
) -> (Vec<JwtPermissionGrant>, Vec<String>) {
    let mut grants = Vec::new();
    let mut tags = Vec::new();

    for raw in scopes {
        let rest = if !resource_server_id.is_empty() {
            let prefix = format!("{resource_server_id}.");
            if let Some(stripped) = raw.strip_prefix(&prefix) {
                stripped
            } else {
                continue;
            }
        } else if let Some((_, after_dot)) = raw.split_once('.')
            && after_dot.contains(':')
        {
            after_dot
        } else {
            raw.as_str()
        };

        if rest == "*" {
            grants.push(JwtPermissionGrant {
                vhost_pattern: "*".into(),
                resource_regex: ".*".into(),
                configure: true,
                write: true,
                read: true,
            });
            continue;
        }

        let Some((perm_kind, target)) = rest.split_once(':') else {
            continue;
        };

        if perm_kind == "tag" {
            if !target.is_empty() {
                tags.push(target.to_owned());
            }
            continue;
        }

        let (configure, write, read) = match perm_kind {
            "configure" => (true, false, false),
            "write" => (false, true, false),
            "read" => (false, false, true),
            "*" => (true, true, true),
            _ => continue,
        };

        let (vhost_pattern, resource_regex) = parse_scope_target(target);
        grants.push(JwtPermissionGrant {
            vhost_pattern,
            resource_regex,
            configure,
            write,
            read,
        });
    }

    (grants, tags)
}

fn parse_scope_target(target: &str) -> (String, String) {
    if target == "*" || target.is_empty() {
        return ("*".into(), ".*".into());
    }
    // Literal default vhost written as "//<regex>" (vhost "/" + separator "/" + regex).
    if let Some(rest) = target.strip_prefix("//") {
        let rx = normalize_scope_regex(rest);
        return ("/".into(), rx);
    }
    if let Some((vh_raw, rx_raw)) = target.split_once('/') {
        let vhost = percent_decode_simple(vh_raw);
        let rx = normalize_scope_regex(rx_raw);
        (vhost, rx)
    } else {
        (percent_decode_simple(target), ".*".into())
    }
}

fn normalize_scope_regex(raw: &str) -> String {
    if raw.is_empty() || raw == "*" || raw == "*/*" {
        ".*".into()
    } else if let Some((res, _rk)) = raw.split_once('/') {
        if res == "*" || res.is_empty() {
            ".*".into()
        } else {
            percent_decode_simple(res)
        }
    } else {
        percent_decode_simple(raw)
    }
}

fn percent_decode_simple(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::{encode_hex, hash_password, regex_is_match, sha256, verify_password};

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            encode_hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            encode_hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn password_hash_and_verify() {
        let h = hash_password("s3cr3t!");
        assert!(verify_password("s3cr3t!", &h));
        assert!(!verify_password("wrong", &h));
    }

    #[test]
    fn permission_regexes_work() {
        assert!(regex_is_match(".*", "anything"));
        assert!(regex_is_match("^$", ""));
        assert!(!regex_is_match("^$", "x"));
        assert!(!regex_is_match("", "x"));
        assert!(regex_is_match("^amq\\.gen-.*", "amq.gen-12345"));
        assert!(!regex_is_match("^amq\\.gen-.*", "orders"));
        assert!(regex_is_match("^(orders|payments)\\.[a-z0-9]+$", "orders.v1"));
        assert!(!regex_is_match("^(orders|payments)\\.[a-z0-9]+$", "shipping.v1"));
    }

    #[test]
    fn regex_engine_resists_redos_depth_and_supports_class_escapes_lazy_and_nullable() {
        // 1) Character-class escapes, lazy quantifiers, and nullable '+' repeat.
        assert!(regex_is_match(r"^[\d]+$", "12345"));
        assert!(!regex_is_match(r"^[\d]+$", "ddd"));
        assert!(regex_is_match(r"^a.*?b$", "axxxb"));
        assert!(regex_is_match(r"^(a?)+b$", "b"));

        // 2) Deeply nested groups must fail safely (return false) without stack overflow.
        let deep = format!("{}a{}", "(".repeat(200), ")".repeat(200));
        assert!(!regex_is_match(&deep, "a"));

        // 3) Catastrophic ReDoS pattern must complete in polynomial time (< 200ms).
        let start = std::time::Instant::now();
        let evil_input = format!("{}c", "a".repeat(28));
        assert!(!regex_is_match("^(a+)+b$", &evil_input));
        assert!(
            start.elapsed() < std::time::Duration::from_millis(200),
            "ReDoS pattern took {:?}",
            start.elapsed()
        );
    }
}

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rustmq_config::JwtAuthConfig;
use serde_json::Value as JsonValue;
use sha2::Sha256;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

pub const RABBIT_HASH_ALGO: &str = "rabbit_password_hashing_sha256";

pub use rustmq_common::sha256;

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
/// Supports both RustMQ's 72-char hex encoding and RabbitMQ's standard Base64 encoding of
/// `salt[4] || sha256(salt || password)`.
pub fn verify_password(password: &str, stored_hash: &str) -> bool {
    let raw = match decode_hex(stored_hash) {
        Some(bytes) if bytes.len() == 36 => bytes,
        _ => match STANDARD.decode(stored_hash) {
            Ok(bytes) if bytes.len() == 36 => bytes,
            _ => return false,
        },
    };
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
const MAX_REGEX_CACHE_ENTRIES: usize = 1024;
const MAX_NFA_STATES: usize = 16_384;

#[derive(Debug, Clone)]
enum NfaInst {
    Match,
    Atom { atom: Atom, next: usize },
    StartAnchor(usize),
    EndAnchor(usize),
    Split(usize, usize),
    Jump(usize),
}

#[derive(Debug)]
struct CompiledRegex {
    states: Vec<NfaInst>,
    start: usize,
}

fn compile_cached_regex(pattern: &str) -> Option<Arc<CompiledRegex>> {
    static CACHE: OnceLock<RwLock<HashMap<String, Option<Arc<CompiledRegex>>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Some(entry) = cache.read().get(pattern) {
        return entry.clone();
    }
    let compiled = parse_regex(pattern).ok().and_then(|expr| {
        let mut states = vec![NfaInst::Match];
        let start = compile_nfa(&expr, &mut states, 0)?;
        Some(Arc::new(CompiledRegex { states, start }))
    });
    let mut guard = cache.write();
    if guard.len() >= MAX_REGEX_CACHE_ENTRIES {
        guard.clear();
    }
    guard.insert(pattern.to_owned(), compiled.clone());
    compiled
}

fn push_nfa_state(states: &mut Vec<NfaInst>, inst: NfaInst) -> Option<usize> {
    if states.len() >= MAX_NFA_STATES {
        return None;
    }
    let id = states.len();
    states.push(inst);
    Some(id)
}

fn compile_nfa(expr: &RegexExpr, states: &mut Vec<NfaInst>, next: usize) -> Option<usize> {
    match expr {
        RegexExpr::Atom(Atom::StartAnchor) => push_nfa_state(states, NfaInst::StartAnchor(next)),
        RegexExpr::Atom(Atom::EndAnchor) => push_nfa_state(states, NfaInst::EndAnchor(next)),
        RegexExpr::Atom(atom) => push_nfa_state(
            states,
            NfaInst::Atom {
                atom: atom.clone(),
                next,
            },
        ),
        RegexExpr::Seq(seq) => {
            let mut target = next;
            for item in seq.iter().rev() {
                target = compile_nfa(item, states, target)?;
            }
            Some(target)
        }
        RegexExpr::Alt(branches) => {
            if branches.is_empty() {
                return Some(next);
            }
            let mut entries = Vec::with_capacity(branches.len());
            for b in branches {
                entries.push(compile_nfa(b, states, next)?);
            }
            let mut cur = entries[0];
            for &entry in &entries[1..] {
                cur = push_nfa_state(states, NfaInst::Split(cur, entry))?;
            }
            Some(cur)
        }
        RegexExpr::Repeat { inner, min, max } => {
            if let Some(m) = max {
                let mut cur = next;
                for _ in *min..*m {
                    let body = compile_nfa(inner, states, cur)?;
                    cur = push_nfa_state(states, NfaInst::Split(body, cur))?;
                }
                for _ in 0..*min {
                    cur = compile_nfa(inner, states, cur)?;
                }
                Some(cur)
            } else if *min >= 1 {
                // Thompson's `e+` layout compiles `inner` once for the loop (linear on nested `+`),
                // then prepends any additional `min - 1` mandatory copies for `{min,}`.
                let split_id = push_nfa_state(states, NfaInst::Jump(next))?;
                let plus_entry = compile_nfa(inner, states, split_id)?;
                states[split_id] = NfaInst::Split(plus_entry, next);
                let mut tail = plus_entry;
                for _ in 1..*min {
                    tail = compile_nfa(inner, states, tail)?;
                }
                Some(tail)
            } else {
                let split_id = push_nfa_state(states, NfaInst::Jump(next))?;
                let body = compile_nfa(inner, states, split_id)?;
                states[split_id] = NfaInst::Split(body, next);
                Some(split_id)
            }
        }
    }
}

#[inline]
fn atom_matches(atom: &Atom, c: char) -> bool {
    match atom {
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
        Atom::StartAnchor | Atom::EndAnchor => false,
    }
}

fn add_eps_closure(
    states: &[NfaInst],
    char_idx: usize,
    text_len: usize,
    seen: &mut [u32],
    gen_stamp: u32,
    out: &mut Vec<usize>,
    stack: &mut Vec<usize>,
) -> bool {
    let mut matched = false;
    while let Some(s) = stack.pop() {
        if seen[s] == gen_stamp {
            continue;
        }
        seen[s] = gen_stamp;
        match &states[s] {
            NfaInst::Match => matched = true,
            NfaInst::Atom { .. } => out.push(s),
            NfaInst::Jump(t) => stack.push(*t),
            NfaInst::Split(a, b) => {
                stack.push(*b);
                stack.push(*a);
            }
            NfaInst::StartAnchor(t) => {
                if char_idx == 0 {
                    stack.push(*t);
                }
            }
            NfaInst::EndAnchor(t) => {
                if char_idx == text_len {
                    stack.push(*t);
                }
            }
        }
    }
    matched
}

fn run_nfa(nfa: &CompiledRegex, text: &str, full_match: bool) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let text_len = chars.len();
    let mut seen = vec![0u32; nfa.states.len()];
    let mut gen_stamp: u32 = 1;
    let mut current = Vec::with_capacity(16);
    let mut next_set = Vec::with_capacity(16);
    let mut stack = Vec::with_capacity(16);

    stack.push(nfa.start);
    let mut matched = add_eps_closure(
        &nfa.states,
        0,
        text_len,
        &mut seen,
        gen_stamp,
        &mut current,
        &mut stack,
    );
    if !full_match && matched {
        return true;
    }
    if text_len == 0 {
        return matched;
    }

    for (i, &c) in chars.iter().enumerate() {
        gen_stamp = gen_stamp.wrapping_add(1);
        if gen_stamp == 0 {
            seen.fill(0);
            gen_stamp = 1;
        }
        next_set.clear();
        for &s in &current {
            if let NfaInst::Atom { atom, next } = &nfa.states[s]
                && atom_matches(atom, c)
            {
                stack.push(*next);
            }
        }
        if !full_match {
            stack.push(nfa.start);
        }
        matched = add_eps_closure(
            &nfa.states,
            i + 1,
            text_len,
            &mut seen,
            gen_stamp,
            &mut next_set,
            &mut stack,
        );
        if !full_match && matched {
            return true;
        }
        std::mem::swap(&mut current, &mut next_set);
        if full_match && current.is_empty() && i + 1 < text_len {
            return false;
        }
    }

    full_match && matched
}

/// Regex matcher for RabbitMQ permissions (`configure`/`write`/`read`) and policy patterns.
///
/// Uses a cached linear-time Thompson NFA (`O(|states| * |text|)` worst-case, immune to ReDoS),
/// supporting `^`, `$`, `.`, `*`, `+`, `?`, lazy quantifiers, `|`, `(...)`, `[abc]`/`[^a-z]`/`[\d\w\s]`,
/// `\d`, `\w`, `\s`, and backslash escapes with unanchored search semantics (matching Erlang `re:run`).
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

    let Some(nfa) = compile_cached_regex(pattern) else {
        return false;
    };
    run_nfa(&nfa, text, false)
}

/// Anchored full-string regex matcher used for OAuth2/JWT resource scope patterns.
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

    let Some(nfa) = compile_cached_regex(pattern) else {
        return false;
    };
    run_nfa(&nfa, text, true)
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
                '{' => {
                    if let Some((min, max)) = parse_bounded_quantifier(chars, pos)? {
                        if *pos < chars.len() && chars[*pos] == '?' {
                            *pos += 1;
                        }
                        atom = RegexExpr::Repeat {
                            inner: Box::new(atom),
                            min,
                            max,
                        };
                    }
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

/// Parses `{m}`, `{m,}`, or `{m,n}` starting at `*pos` (pointing to `'{'`).
///
/// - Returns `Ok(Some((min, max)))` and advances `*pos` past `'}'` on a valid quantifier.
/// - Returns `Ok(None)` without advancing `*pos` if the brace sequence is not numeric syntax
///   (matching PCRE / Erlang `re`, where e.g. `{foo}` is treated literally).
/// - Returns `Err(())` for invalid numeric bounds (`min > max` or exceeding `MAX_NFA_STATES`).
fn parse_bounded_quantifier(
    chars: &[char],
    pos: &mut usize,
) -> Result<Option<(usize, Option<usize>)>, ()> {
    let mut p = *pos + 1;
    let min_start = p;
    let mut min: usize = 0;
    let mut min_overflow = false;
    while p < chars.len() && chars[p].is_ascii_digit() {
        let d = (chars[p] as u8 - b'0') as usize;
        match min.checked_mul(10).and_then(|v| v.checked_add(d)) {
            Some(v) if v <= MAX_NFA_STATES => min = v,
            _ => min_overflow = true,
        }
        p += 1;
    }
    if p == min_start || p >= chars.len() {
        return Ok(None);
    }
    if chars[p] == '}' {
        if min_overflow {
            return Err(());
        }
        *pos = p + 1;
        return Ok(Some((min, Some(min))));
    }
    if chars[p] != ',' {
        return Ok(None);
    }
    p += 1;
    if p >= chars.len() {
        return Ok(None);
    }
    if chars[p] == '}' {
        if min_overflow {
            return Err(());
        }
        *pos = p + 1;
        return Ok(Some((min, None)));
    }
    let max_start = p;
    let mut max: usize = 0;
    let mut max_overflow = false;
    while p < chars.len() && chars[p].is_ascii_digit() {
        let d = (chars[p] as u8 - b'0') as usize;
        match max.checked_mul(10).and_then(|v| v.checked_add(d)) {
            Some(v) if v <= MAX_NFA_STATES => max = v,
            _ => max_overflow = true,
        }
        p += 1;
    }
    if p == max_start || p >= chars.len() || chars[p] != '}' {
        return Ok(None);
    }
    if min_overflow || max_overflow || max < min {
        return Err(());
    }
    *pos = p + 1;
    Ok(Some((min, Some(max))))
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JwtPermAction {
    Configure,
    Write,
    Read,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VHostMatch {
    /// Matches any virtual host (explicit unencoded `*` wildcard in scope).
    Any,
    /// Matches a single literal virtual host name (including a literal vhost named `"*"` encoded as `%2A`).
    Literal(String),
}

impl VHostMatch {
    pub fn matches(&self, vhost: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Literal(expected) => expected == vhost,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JwtPermissionGrant {
    pub vhost_pattern: VHostMatch,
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
    jwt.grants.iter().any(|g| g.vhost_pattern.matches(vhost))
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
            && g.vhost_pattern.matches(vhost)
            && resource_matches(&g.resource_regex, resource)
    })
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
        } else {
            // When resource_server_id is unconfigured, only accept bare RabbitMQ scopes
            // (never strip arbitrary foreign '<other_app>.' prefixes).
            raw.as_str()
        };

        if rest == "*" {
            grants.push(JwtPermissionGrant {
                vhost_pattern: VHostMatch::Any,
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

        let Some((vhost_pattern, resource_regex)) = parse_scope_target(target) else {
            continue;
        };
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

fn parse_scope_target(target: &str) -> Option<(VHostMatch, String)> {
    if target.is_empty() {
        return None;
    }
    if target == "*" {
        return Some((VHostMatch::Any, ".*".into()));
    }
    // Literal default vhost written as "//<regex>" (vhost "/" + separator "/" + regex).
    if let Some(rest) = target.strip_prefix("//") {
        let rx = normalize_scope_regex(rest)?;
        return Some((VHostMatch::Literal("/".into()), rx));
    }
    let (vh_raw, rx_raw) = target.split_once('/')?;
    if vh_raw.is_empty() {
        return None;
    }
    // Determine wildcard BEFORE percent-decoding so "%2A" stays a literal "*" vhost,
    // never escalating to wildcard access across all vhosts.
    let vhost = if vh_raw == "*" {
        VHostMatch::Any
    } else {
        VHostMatch::Literal(percent_decode_simple(vh_raw))
    };
    let rx = normalize_scope_regex(rx_raw)?;
    Some((vhost, rx))
}

fn normalize_scope_regex(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    if raw == "*" {
        return Some(".*".into());
    }
    if let Some((res, rk)) = raw.split_once('/') {
        if res.is_empty() || rk.is_empty() {
            return None;
        }
        // Only accept 3-part topic scopes when the routing-key segment is an unrestricted wildcard;
        // never silently drop a narrower routing-key constraint and escalate to full exchange access.
        if rk != "*" {
            return None;
        }
        if res == "*" {
            Some(".*".into())
        } else {
            Some(percent_decode_simple(res))
        }
    } else {
        Some(percent_decode_simple(raw))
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

        // 3) Catastrophic ReDoS pattern at full AMQP 255-byte name length must run in linear time (< 50ms).
        let start = std::time::Instant::now();
        let evil_input = format!("{}c", "a".repeat(255));
        assert!(!regex_is_match("^(a+)+b$", &evil_input));
        assert!(
            start.elapsed() < std::time::Duration::from_millis(50),
            "ReDoS pattern at N=255 took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn jwt_scope_parser_rejects_empty_targets_topic_escalation_foreign_prefixes_and_vhost_dot_regex() {
        use super::{JwtPermAction, VerifiedJwt, jwt_has_permission, jwt_has_vhost_access, parse_rabbitmq_scopes};

        // 1) Empty target or empty resource segment must NEVER escalate to wildcard.
        let (grants, _) = parse_rabbitmq_scopes(
            &[
                "rabbitmq.configure:".into(),
                "rabbitmq.write:".into(),
                "rabbitmq.read:prod/".into(),
                "rabbitmq.read:prod//secret".into(),
                "rabbitmq.read:/orders".into(),
            ],
            "rabbitmq",
        );
        assert!(
            grants.is_empty(),
            "malformed empty scope targets/segments must be rejected, got {grants:?}"
        );

        // 2) 3-part scope with non-wildcard routing-key constraint must NOT silently drop the constraint.
        let (grants, _) = parse_rabbitmq_scopes(
            &["rabbitmq.write:prod/amq.topic/tenant-a.*".into()],
            "rabbitmq",
        );
        assert!(
            grants.is_empty(),
            "non-wildcard routing-key scope must not escalate to unrestricted exchange write: {grants:?}"
        );
        // 3-part scope with explicit wildcard routing key ('*') remains valid.
        let (grants_wild_rk, _) = parse_rabbitmq_scopes(
            &["rabbitmq.write:prod/amq.topic/*".into()],
            "rabbitmq",
        );
        assert_eq!(grants_wild_rk.len(), 1);

        // 3) Empty resource_server_id must NOT accept foreign '<other_app>.*' scopes/tags.
        let (foreign_grants, foreign_tags) = parse_rabbitmq_scopes(
            &[
                "other_app.tag:administrator".into(),
                "other_app.read:*/*".into(),
            ],
            "",
        );
        assert!(foreign_grants.is_empty(), "foreign service grants must be ignored: {foreign_grants:?}");
        assert!(foreign_tags.is_empty(), "foreign service tags must be ignored: {foreign_tags:?}");

        // 4) Vhost names with regex metacharacters like '.' must match literally.
        let (dot_grants, _) = parse_rabbitmq_scopes(&["rabbitmq.read:prod.1/orders".into()], "rabbitmq");
        let jwt = VerifiedJwt {
            subject: "u".into(),
            exp: u64::MAX,
            issuer: None,
            grants: dot_grants,
            tags: Vec::new(),
        };
        assert!(jwt_has_vhost_access(&jwt, "prod.1"));
        assert!(jwt_has_permission(&jwt, "prod.1", "orders", JwtPermAction::Read));
        assert!(
            !jwt_has_vhost_access(&jwt, "prodX1"),
            "literal vhost 'prod.1' must not regex-match 'prodX1'"
        );
    }

    #[test]
    fn regex_nfa_bounds_nested_plus_and_bounded_quantifier_states() {
        use super::compile_cached_regex;

        // 1) Nested '+' quantifiers must compile linearly (1 copy per level, not 2^depth!).
        let nested_plus_16 = format!("^{}a{}$", "(".repeat(16), "+)".repeat(16));
        let compiled = compile_cached_regex(&nested_plus_16).expect("depth-16 nested '+' compiles");
        assert!(
            compiled.states.len() < 256,
            "depth-16 nested '+' must compile linearly, got {} NFA states",
            compiled.states.len()
        );
        assert!(regex_is_match(&nested_plus_16, "aaa"));
        assert!(!regex_is_match(&nested_plus_16, "bbb"));

        // 2) Deeply nested '+' (depth=50) must still compile quickly and match accurately.
        let nested_plus_50 = format!("^{}a{}$", "(".repeat(50), "+)".repeat(50));
        let compiled50 = compile_cached_regex(&nested_plus_50).expect("depth-50 nested '+' compiles");
        assert!(compiled50.states.len() < 512);
        assert!(regex_is_match(&nested_plus_50, "aaaa"));

        // 3) Direct NFA compilation with nested bounded Repeat must fail closed via MAX_NFA_STATES instead of OOM.
        let mut expr = super::RegexExpr::Atom(super::Atom::Literal('a'));
        for _ in 0..8 {
            expr = super::RegexExpr::Repeat {
                inner: Box::new(expr),
                min: 10,
                max: Some(10),
            };
        }
        let mut states = vec![super::NfaInst::Match];
        assert!(
            super::compile_nfa(&expr, &mut states, 0).is_none(),
            "exponentially exploding Repeat AST must be rejected cleanly by MAX_NFA_STATES"
        );
        assert!(states.len() <= super::MAX_NFA_STATES);
    }

    #[test]
    fn percent_encoded_asterisk_vhost_does_not_escalate_to_wildcard() {
        use super::{
            JwtPermAction, VerifiedJwt, jwt_has_permission, jwt_has_vhost_access,
            parse_rabbitmq_scopes,
        };
        let (encoded_grants, _) =
            parse_rabbitmq_scopes(&["rabbitmq.read:%2A/orders".into()], "rabbitmq");
        assert_eq!(encoded_grants.len(), 1);
        let jwt = VerifiedJwt {
            subject: "scoped".into(),
            exp: u64::MAX,
            issuer: None,
            grants: encoded_grants,
            tags: Vec::new(),
        };
        assert!(jwt_has_vhost_access(&jwt, "*"));
        assert!(
            !jwt_has_vhost_access(&jwt, "/"),
            "%2A must match only literal vhost '*', never wildcard '/'"
        );
        assert!(
            !jwt_has_permission(&jwt, "prod", "orders", JwtPermAction::Read),
            "%2A must never escalate to wildcard access on 'prod'"
        );

        let (wild_grants, _) =
            parse_rabbitmq_scopes(&["rabbitmq.read:*/orders".into()], "rabbitmq");
        let wild_jwt = VerifiedJwt {
            subject: "wild".into(),
            exp: u64::MAX,
            issuer: None,
            grants: wild_grants,
            tags: Vec::new(),
        };
        assert!(jwt_has_vhost_access(&wild_jwt, "/"));
        assert!(jwt_has_permission(&wild_jwt, "prod", "orders", JwtPermAction::Read));
    }

    #[test]
    fn verify_password_supports_rabbitmq_standard_base64_hashes() {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD;

        let salt = [0x12u8, 0x34, 0x56, 0x78];
        let mut input = Vec::new();
        input.extend_from_slice(&salt);
        input.extend_from_slice(b"rabbit-pass");
        let digest = sha256(&input);
        let mut raw = Vec::with_capacity(36);
        raw.extend_from_slice(&salt);
        raw.extend_from_slice(&digest);
        let b64_hash = STANDARD.encode(&raw);

        assert!(
            verify_password("rabbit-pass", &b64_hash),
            "RabbitMQ standard Base64 salted SHA-256 hash must verify"
        );
        assert!(!verify_password("wrong-pass", &b64_hash));
    }

    #[test]
    fn regex_supports_bounded_quantifiers_and_bounds_expansion() {
        assert!(regex_is_match(r"^orders-[0-9]{4}$", "orders-2026"));
        assert!(!regex_is_match(r"^orders-[0-9]{4}$", "orders-202"));
        assert!(!regex_is_match(r"^orders-[0-9]{4}$", "orders-20265"));

        assert!(regex_is_match(r"^a{2,}$", "aa"));
        assert!(regex_is_match(r"^a{2,}$", "aaaaa"));
        assert!(!regex_is_match(r"^a{2,}$", "a"));

        assert!(regex_is_match(r"^x{1,3}y$", "xy"));
        assert!(regex_is_match(r"^x{1,3}y$", "xxxy"));
        assert!(!regex_is_match(r"^x{1,3}y$", "y"));
        assert!(!regex_is_match(r"^x{1,3}y$", "xxxxy"));

        assert!(regex_is_match(r"^a{0,2}?b$", "b"));
        assert!(regex_is_match(r"^a{0,2}?b$", "aab"));

        // Invalid range min > max must fail closed.
        assert!(!regex_is_match(r"^a{5,2}$", "aaa"));
        // Malformed brace sequence treated literally (matching PCRE / Erlang re).
        assert!(regex_is_match(r"^a{foo}$", "a{foo}"));
        // Huge bounded quantifier explosion must fail closed cleanly via MAX_NFA_STATES.
        assert!(!regex_is_match(r"^((((a{10}){10}){10}){10})$", "aaaa"));
    }
}

use uuid::Uuid;

use crate::types::{BindingDestinationType, BindingMeta, FieldTable, FieldValue};

/// Exact AMQP 0-9-1 topic exchange routing match.
///
/// Words are separated by `.`.
/// - `*` matches exactly one word.
/// - `#` matches zero or more words.
pub fn match_topic(binding_key: &str, routing_key: &str) -> bool {
    let pattern: Vec<&str> = split_topic_words(binding_key);
    let words: Vec<&str> = split_topic_words(routing_key);

    let p_len = pattern.len();
    let w_len = words.len();

    // Iterative DP: dp[j] = whether pattern[..i] matches words[..j].
    let mut prev = vec![false; w_len + 1];
    let mut curr = vec![false; w_len + 1];
    prev[0] = true;

    for pat_word in &pattern {
        curr.fill(false);
        if *pat_word == "#" {
            // '#' matches 0 words (prev[j]) or extends a match across more words (curr[j-1]).
            curr[0] = prev[0];
            for j in 1..=w_len {
                curr[j] = prev[j] || curr[j - 1];
            }
        } else {
            for j in 1..=w_len {
                if prev[j - 1] && (*pat_word == "*" || *pat_word == words[j - 1]) {
                    curr[j] = true;
                }
            }
        }
        std::mem::swap(&mut prev, &mut curr);
    }

    let _ = p_len;
    prev[w_len]
}

fn split_topic_words(key: &str) -> Vec<&str> {
    if key.is_empty() {
        Vec::new()
    } else {
        key.split('.').collect()
    }
}

/// Exact AMQP 0-9-1 headers exchange matching supporting `x-match`:
/// `"all"` (default), `"any"`, `"all-with-x"`, and `"any-with-x"`.
pub fn match_headers(binding_args: &FieldTable, msg_headers: Option<&FieldTable>) -> bool {
    let mode = binding_args
        .get("x-match")
        .and_then(FieldValue::as_str)
        .unwrap_or("all");

    let (require_all, include_x) = match mode {
        "any" => (false, false),
        "any-with-x" => (false, true),
        "all-with-x" => (true, true),
        _ => (true, false),
    };

    let empty = FieldTable::new();
    let headers = msg_headers.unwrap_or(&empty);

    let mut matched_any = false;
    let mut condition_count = 0usize;

    for (k, expected) in binding_args {
        if k == "x-match" {
            continue;
        }
        if !include_x && k.starts_with("x-") {
            continue;
        }
        condition_count += 1;

        let cond_ok = match headers.get(k) {
            Some(actual) => {
                // RabbitMQ treats `Void` in binding arguments as "header key must exist".
                matches!(expected, FieldValue::Void) || field_values_equal(expected, actual)
            }
            None => false,
        };

        if require_all {
            if !cond_ok {
                return false;
            }
        } else if cond_ok {
            matched_any = true;
        }
    }

    if require_all {
        true
    } else {
        condition_count > 0 && matched_any
    }
}

fn field_values_equal(a: &FieldValue, b: &FieldValue) -> bool {
    if a == b {
        return true;
    }
    if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
        return ai == bi;
    }
    false
}

/// Extract extra routing keys from `CC` and `BCC` headers and strip `BCC` prior to delivery.
pub fn extract_cc_bcc_and_strip(headers: &mut Option<FieldTable>) -> Vec<String> {
    let Some(tbl) = headers.as_mut() else {
        return Vec::new();
    };
    let mut extra_keys = Vec::new();

    if let Some(FieldValue::FieldArray(items)) = tbl.get("CC") {
        for item in items {
            if let Some(s) = item.as_str() {
                extra_keys.push(s.to_owned());
            }
        }
    }
    if let Some(FieldValue::FieldArray(items)) = tbl.remove("BCC") {
        for item in items {
            if let Some(s) = item.as_str() {
                extra_keys.push(s.to_owned());
            }
        }
    }

    extra_keys
}

/// 64-bit FNV-1a hash used for `x-consistent-hash` exchange ring placement.
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut hash = OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn fnv1a_64_parts(parts: &[&[u8]]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut hash = OFFSET_BASIS;
    for part in parts {
        for &b in *part {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(PRIME);
        }
    }
    hash
}

/// Resolve the hash key for an `x-consistent-hash` exchange: uses the configured `hash-header`
/// exchange argument when present, otherwise falls back to the message `routing_key`.
pub fn extract_consistent_hash_key(
    exchange_args: &FieldTable,
    routing_key: &str,
    headers: Option<&FieldTable>,
) -> String {
    let Some(header_name) = exchange_args.get("hash-header").and_then(FieldValue::as_str) else {
        return routing_key.to_owned();
    };
    let Some(val) = headers.and_then(|h| h.get(header_name)) else {
        return String::new();
    };
    match val {
        FieldValue::LongString(s) => s.clone(),
        FieldValue::Bool(b) => b.to_string(),
        v => v
            .as_i64()
            .map(|n| n.to_string())
            .unwrap_or_else(|| v.to_json().to_string()),
    }
}

/// 64-bit avalanche finalizer (Murmur3 fmix64) applied after FNV-1a so sequential keys
/// and virtual ring point indices distribute uniformly across the 64-bit hash ring.
fn avalanche64(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^= h >> 33;
    h
}

/// Pre-sorted consistent-hash ring cached per `x-consistent-hash` exchange and invalidated on bind/unbind.
#[derive(Debug, Clone)]
pub struct ConsistentHashRing {
    targets: Vec<(BindingDestinationType, String)>,
    points: Vec<(u64, usize)>,
}

impl ConsistentHashRing {
    pub fn build(bindings: &[&BindingMeta]) -> Self {
        const POINTS_PER_WEIGHT: usize = 10;
        const MAX_WEIGHT: u32 = 1000;

        let mut targets = Vec::with_capacity(bindings.len());
        let mut points: Vec<(u64, usize)> = Vec::new();
        for (idx, b) in bindings.iter().enumerate() {
            targets.push((b.destination_type, b.destination.clone()));
            let weight = b
                .routing_key
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|&w| w > 0)
                .unwrap_or(1)
                .min(MAX_WEIGHT);
            let count = (weight as usize) * POINTS_PER_WEIGHT;
            let dt = match b.destination_type {
                BindingDestinationType::Queue => b"q".as_slice(),
                BindingDestinationType::Exchange => b"e".as_slice(),
            };
            for p in 0..count {
                let p_bytes = (p as u32).to_be_bytes();
                let h = avalanche64(fnv1a_64_parts(&[
                    dt,
                    b":",
                    b.destination.as_bytes(),
                    b":",
                    b.properties_key.as_bytes(),
                    b"#",
                    &p_bytes,
                ]));
                points.push((h, idx));
            }
        }
        points.sort_unstable_by_key(|&(h, idx)| (h, idx));
        Self { targets, points }
    }

    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    pub fn select(&self, hash_input: &str) -> Option<(BindingDestinationType, &str)> {
        if self.points.is_empty() {
            return None;
        }
        let key_hash = avalanche64(fnv1a_64(hash_input.as_bytes()));
        let pos = self.points.partition_point(|&(h, _)| h < key_hash);
        let chosen_idx = if pos < self.points.len() {
            self.points[pos].1
        } else {
            self.points[0].1
        };
        let (dt, dest) = &self.targets[chosen_idx];
        Some((*dt, dest.as_str()))
    }
}

/// Select a single binding from an `x-consistent-hash` exchange using an FNV-1a ring weighted by
/// each binding's integer `routing_key` (default weight 1, 10 virtual points per unit weight).
pub fn select_consistent_hash_binding<'a>(
    bindings: &[&'a BindingMeta],
    hash_input: &str,
) -> Option<&'a BindingMeta> {
    let ring = ConsistentHashRing::build(bindings);
    if ring.is_empty() {
        return None;
    }
    let key_hash = avalanche64(fnv1a_64(hash_input.as_bytes()));
    let pos = ring.points.partition_point(|&(h, _)| h < key_hash);
    let chosen_idx = if pos < ring.points.len() {
        ring.points[pos].1
    } else {
        ring.points[0].1
    };
    Some(bindings[chosen_idx])
}

/// Select a single binding uniformly at random for an `x-random` exchange.
pub fn select_random_binding<'a>(bindings: &[&'a BindingMeta]) -> Option<&'a BindingMeta> {
    if bindings.is_empty() {
        return None;
    }
    std::thread_local! {
        // Thread-local xorshift64* seeded once per thread to avoid per-publish OS CSPRNG syscalls.
        static FAST_RNG: std::cell::Cell<u64> = std::cell::Cell::new({
            let seed = Uuid::new_v4().as_u128();
            let mixed = (seed as u64) ^ ((seed >> 64) as u64);
            if mixed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                mixed
            }
        });
    }
    let next = FAST_RNG.with(|cell| {
        let mut x = cell.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        cell.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    });
    let idx = (next as usize) % bindings.len();
    Some(bindings[idx])
}

#[cfg(test)]
mod tests {
    use super::{extract_cc_bcc_and_strip, match_headers, match_topic};
    use crate::types::{FieldTable, FieldValue};

    #[test]
    fn topic_matching_spec_cases() {
        assert!(match_topic("", ""));
        assert!(match_topic("#", ""));
        assert!(match_topic("#", "a.b.c"));
        assert!(!match_topic("*", ""));
        assert!(match_topic("*", "a"));
        assert!(!match_topic("*", "a.b"));
        assert!(match_topic("*.orange.*", "quick.orange.rabbit"));
        assert!(match_topic("*.orange.*", "lazy.orange.elephant"));
        assert!(!match_topic("*.orange.*", "quick.orange.male.rabbit"));
        assert!(match_topic("*.*.rabbit", "quick.orange.rabbit"));
        assert!(match_topic("lazy.#", "lazy"));
        assert!(match_topic("lazy.#", "lazy.orange.male.rabbit"));
        assert!(match_topic("a.#.b", "a.b"));
        assert!(match_topic("a.#.b", "a.x.y.b"));
        assert!(!match_topic("a.#.b", "a.x.y.c"));
    }

    #[test]
    fn headers_matching_all_and_any() {
        let mut binding = FieldTable::new();
        binding.insert("x-match".into(), FieldValue::LongString("all".into()));
        binding.insert("format".into(), FieldValue::LongString("pdf".into()));
        binding.insert("type".into(), FieldValue::LongString("report".into()));

        let mut hdrs = FieldTable::new();
        hdrs.insert("format".into(), FieldValue::LongString("pdf".into()));
        assert!(!match_headers(&binding, Some(&hdrs)));

        hdrs.insert("type".into(), FieldValue::LongString("report".into()));
        assert!(match_headers(&binding, Some(&hdrs)));

        binding.insert("x-match".into(), FieldValue::LongString("any".into()));
        hdrs.remove("type");
        assert!(match_headers(&binding, Some(&hdrs)));
    }

    #[test]
    fn cc_and_bcc_extracts_and_strips_bcc() {
        let mut tbl = FieldTable::new();
        tbl.insert(
            "CC".into(),
            FieldValue::FieldArray(vec![FieldValue::LongString("k1".into())]),
        );
        tbl.insert(
            "BCC".into(),
            FieldValue::FieldArray(vec![FieldValue::LongString("k2".into())]),
        );
        let mut opt = Some(tbl);
        let extra = extract_cc_bcc_and_strip(&mut opt);
        assert_eq!(extra, vec!["k1".to_string(), "k2".to_string()]);
        let after = opt.unwrap();
        assert!(after.contains_key("CC"));
        assert!(!after.contains_key("BCC"));
    }
}

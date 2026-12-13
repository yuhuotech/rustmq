use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static SEQ: AtomicU64 = AtomicU64::new(1);

pub fn env_or(key: &str, fallback: &str) -> String {
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

pub fn env_u16_or(key: &str, fallback: u16) -> u16 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(fallback)
}

pub fn host() -> String {
    env_or("RUSTMQ_HOST", "127.0.0.1")
}

pub fn amqp_port() -> u16 {
    env_u16_or("RUSTMQ_AMQP_PORT", 25672)
}

pub fn stream_port() -> u16 {
    env_u16_or("RUSTMQ_STREAM_PORT", 25552)
}

pub fn mqtt_port() -> u16 {
    env_u16_or("RUSTMQ_MQTT_PORT", 21883)
}

pub fn mgmt_addr() -> String {
    env_or("RUSTMQ_MGMT_ADDR", &format!("{}:25673", host()))
}

pub fn grpc_addr() -> String {
    env_or("RUSTMQ_GRPC_ADDR", &format!("{}:28081", host()))
}

pub fn amqp_uri(user: &str, pass: &str, vhost_encoded: &str) -> String {
    format!("amqp://{user}:{pass}@{}:{}/{vhost_encoded}", host(), amqp_port())
}

pub fn amqp_default_uri() -> String {
    amqp_uri("guest", "guest", "%2f")
}

pub fn amqp10_url(user: &str, pass: &str) -> String {
    format!("amqp://{user}:{pass}@{}:{}", host(), amqp_port())
}

pub fn mgmt_base_url() -> String {
    format!("http://{}", mgmt_addr())
}

/// Generate a collision-free identifier using timestamp, PID, and monotonic sequence.
pub fn unique_name(prefix: &str) -> String {
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() & 0xffff_ffff)
        .unwrap_or(0);
    let pid = std::process::id();
    format!("{prefix}.{pid}.{nanos:x}.{seq}")
}

/// Generate a RocketMQ-safe topic/group identifier (alphanumeric, `_`, `-`).
pub fn unique_rmq_name(prefix: &str) -> String {
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() & 0xffff_ffff)
        .unwrap_or(0);
    let pid = std::process::id();
    format!("{prefix}_{pid}_{nanos:x}_{seq}")
}

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(B64_TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub fn base64_decode(input: &str) -> Result<Vec<u8>, String> {
    let clean: Vec<u8> = input
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if !clean.len().is_multiple_of(4) {
        return Err(format!("invalid base64 length: {}", clean.len()));
    }
    let val = |b: u8| -> Result<u8, String> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(format!("invalid base64 char: {}", b as char)),
        }
    };
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for chunk in clean.chunks(4) {
        let c0 = val(chunk[0])? as u32;
        let c1 = val(chunk[1])? as u32;
        let pad2 = chunk[2] == b'=';
        let pad3 = chunk[3] == b'=';
        let c2 = if pad2 { 0 } else { val(chunk[2])? as u32 };
        let c3 = if pad3 { 0 } else { val(chunk[3])? as u32 };
        let triple = (c0 << 18) | (c1 << 12) | (c2 << 6) | c3;
        out.push(((triple >> 16) & 0xff) as u8);
        if !pad2 {
            out.push(((triple >> 8) & 0xff) as u8);
        }
        if !pad3 {
            out.push((triple & 0xff) as u8);
        }
    }
    Ok(out)
}

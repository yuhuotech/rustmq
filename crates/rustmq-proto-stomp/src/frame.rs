use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Maximum permitted size of the command + header block of a single STOMP frame (64 KiB).
pub const MAX_HEADER_SECTION_BYTES: usize = 64 * 1024;
/// Maximum number of headers allowed on a single STOMP frame.
pub const MAX_HEADERS: usize = 1024;
/// Maximum permitted body payload size for a single STOMP frame (64 MiB).
pub const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// Negotiated STOMP protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StompVersion {
    V1_0,
    V1_1,
    V1_2,
}

impl StompVersion {
    /// Wire string representation of the STOMP version.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1_0 => "1.0",
            Self::V1_1 => "1.1",
            Self::V1_2 => "1.2",
        }
    }

    /// Parse a single version token (`"1.0"`, `"1.1"`, or `"1.2"`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "1.0" => Some(Self::V1_0),
            "1.1" => Some(Self::V1_1),
            "1.2" => Some(Self::V1_2),
            _ => None,
        }
    }

    /// Negotiate the highest STOMP version supported by both client and server.
    ///
    /// Per STOMP 1.1/1.2:
    /// - If `accept-version` is omitted, negotiate `1.0`.
    /// - Otherwise, pick the highest version in the comma-separated list supported by the server.
    pub fn negotiate(accept_version: Option<&str>) -> std::result::Result<Self, String> {
        let Some(raw) = accept_version else {
            return Ok(Self::V1_0);
        };
        let mut best: Option<Self> = None;
        for token in raw.split(',') {
            if let Some(ver) = Self::parse(token)
                && best.is_none_or(|cur| ver > cur)
            {
                best = Some(ver);
            }
        }
        best.ok_or_else(|| "Supported protocol versions are 1.2 1.1 1.0".to_owned())
    }
}

impl fmt::Display for StompVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// All standard STOMP 1.0 / 1.1 / 1.2 client and server commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StompCommand {
    // Client commands
    Connect,
    Stomp,
    Send,
    Subscribe,
    Unsubscribe,
    Ack,
    Nack,
    Begin,
    Commit,
    Abort,
    Disconnect,
    // Server commands
    Connected,
    Message,
    Receipt,
    Error,
}

impl StompCommand {
    /// Wire command name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connect => "CONNECT",
            Self::Stomp => "STOMP",
            Self::Send => "SEND",
            Self::Subscribe => "SUBSCRIBE",
            Self::Unsubscribe => "UNSUBSCRIBE",
            Self::Ack => "ACK",
            Self::Nack => "NACK",
            Self::Begin => "BEGIN",
            Self::Commit => "COMMIT",
            Self::Abort => "ABORT",
            Self::Disconnect => "DISCONNECT",
            Self::Connected => "CONNECTED",
            Self::Message => "MESSAGE",
            Self::Receipt => "RECEIPT",
            Self::Error => "ERROR",
        }
    }

    /// Parse a STOMP command token.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "CONNECT" => Some(Self::Connect),
            "STOMP" => Some(Self::Stomp),
            "SEND" => Some(Self::Send),
            "SUBSCRIBE" => Some(Self::Subscribe),
            "UNSUBSCRIBE" => Some(Self::Unsubscribe),
            "ACK" => Some(Self::Ack),
            "NACK" => Some(Self::Nack),
            "BEGIN" => Some(Self::Begin),
            "COMMIT" => Some(Self::Commit),
            "ABORT" => Some(Self::Abort),
            "DISCONNECT" => Some(Self::Disconnect),
            "CONNECTED" => Some(Self::Connected),
            "MESSAGE" => Some(Self::Message),
            "RECEIPT" => Some(Self::Receipt),
            "ERROR" => Some(Self::Error),
            _ => None,
        }
    }

    /// Returns `true` if header escaping applies to this frame under STOMP 1.1/1.2.
    ///
    /// Per STOMP 1.1/1.2 specification, `CONNECT` and `CONNECTED` (and `STOMP`) do NOT escape
    /// header octets for backwards compatibility with STOMP 1.0.
    pub const fn uses_header_escaping(self, version: StompVersion) -> bool {
        !matches!(version, StompVersion::V1_0)
            && !matches!(self, Self::Connect | Self::Stomp | Self::Connected)
    }
}

impl fmt::Display for StompCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Decoded STOMP frame preserving exact header order and raw binary payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StompFrame {
    pub command: StompCommand,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl StompFrame {
    /// Construct a frame with an empty header list and empty body.
    pub fn new(command: StompCommand) -> Self {
        Self {
            command,
            headers: Vec::new(),
            body: Bytes::new(),
        }
    }

    /// Append a header entry in builder style.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Set the frame body in builder style.
    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// Push a header entry onto this frame.
    pub fn push_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.headers.push((name.into(), value.into()));
    }

    /// Return the first header value matching `name`.
    ///
    /// Per STOMP 1.1/1.2, when repeated headers are present, only the first entry is used.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Serialize this frame into wire bytes for the given STOMP version.
    pub fn encode(&self, version: StompVersion) -> Bytes {
        serialize_frame(self, version)
    }
}

/// Result of parsing the next element from a STOMP byte stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StompPacket {
    /// Empty EOL heartbeat (`\n` or `\r\n`).
    Heartbeat,
    /// Complete STOMP frame.
    Frame(StompFrame),
}

/// Errors emitted while decoding STOMP frames from a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StompParseError {
    MalformedEol,
    InvalidUtf8,
    UnknownCommand(String),
    InvalidHeader(String),
    InvalidEscape(String),
    InvalidContentLength(String),
    MissingNullTerminator,
    HeaderTooLarge,
    TooManyHeaders,
    BodyTooLarge,
}

impl fmt::Display for StompParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MalformedEol => f.write_str("malformed CR without LF in STOMP stream"),
            Self::InvalidUtf8 => f.write_str("STOMP command or header is not valid UTF-8"),
            Self::UnknownCommand(cmd) => write!(f, "unknown STOMP command '{cmd}'"),
            Self::InvalidHeader(msg) => write!(f, "invalid STOMP header: {msg}"),
            Self::InvalidEscape(seq) => write!(f, "invalid STOMP header escape sequence '{seq}'"),
            Self::InvalidContentLength(val) => {
                write!(f, "invalid STOMP content-length header '{val}'")
            }
            Self::MissingNullTerminator => {
                f.write_str("expected NUL octet after STOMP content-length body")
            }
            Self::HeaderTooLarge => f.write_str("STOMP frame header section exceeds maximum size"),
            Self::TooManyHeaders => f.write_str("STOMP frame exceeds maximum header count"),
            Self::BodyTooLarge => f.write_str("STOMP frame body exceeds maximum size"),
        }
    }
}

impl std::error::Error for StompParseError {}

/// Escape a header name or value according to STOMP 1.1/1.2 rules.
///
/// - STOMP 1.2 escapes: `\` -> `\\`, `\r` -> `\r`, `\n` -> `\n`, `:` -> `\c` (strips `\0`).
/// - STOMP 1.1 escapes: `\` -> `\\`, `\n` -> `\n`, `:` -> `\c` (strips `\r` and `\0`).
/// - STOMP 1.0 defines no escape syntax; strips raw `\r`, `\n`, and `\0` to prevent frame injection.
pub fn encode_header_value(raw: &str, version: StompVersion) -> String {
    if version == StompVersion::V1_0 {
        return raw
            .chars()
            .filter(|&c| c != '\r' && c != '\n' && c != '\0')
            .collect();
    }
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\0' => {}
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' if version == StompVersion::V1_2 => out.push_str("\\r"),
            '\r' => {}
            ':' => out.push_str("\\c"),
            other => out.push(other),
        }
    }
    out
}

fn sanitize_raw_header(raw: &str, strip_colon: bool) -> String {
    raw.chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '\0' && (!strip_colon || c != ':'))
        .collect()
}

/// Unescape a header name or value according to STOMP 1.1/1.2 rules.
///
/// Undefined escape sequences are rejected as fatal protocol errors per STOMP 1.1/1.2.
pub fn decode_header_value(
    encoded: &str,
    version: StompVersion,
) -> std::result::Result<String, StompParseError> {
    if version == StompVersion::V1_0 || !encoded.contains('\\') {
        return Ok(encoded.to_owned());
    }
    let mut out = String::with_capacity(encoded.len());
    let mut chars = encoded.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('n') => out.push('\n'),
            Some('c') => out.push(':'),
            Some('r') if version == StompVersion::V1_2 => out.push('\r'),
            Some(other) => {
                return Err(StompParseError::InvalidEscape(format!("\\{other}")));
            }
            None => {
                return Err(StompParseError::InvalidEscape("\\".to_owned()));
            }
        }
    }
    Ok(out)
}

/// Parse the next STOMP packet (heartbeat EOL or complete frame) using STOMP 1.2 rules.
///
/// Leaves `buf` unmodified and returns `Ok(None)` when more bytes are required.
pub fn parse_frame(buf: &mut BytesMut) -> std::result::Result<Option<StompPacket>, StompParseError> {
    parse_frame_with_version(buf, StompVersion::V1_2)
}

#[derive(Debug)]
struct PendingStompHeader {
    command: StompCommand,
    headers: Vec<(String, String)>,
    body_start: usize,
    content_length: Option<usize>,
    /// Next byte offset in `buf` to scan for terminating NUL (0x00) when `content-length` is absent.
    nul_scan_pos: usize,
}

/// Incremental STOMP frame decoder that retains parsed header state and NUL-terminator scan
/// progress across fragmented TCP reads, keeping body scanning O(N) instead of O(N^2).
#[derive(Debug, Default)]
pub struct StompFrameDecoder {
    pending: Option<PendingStompHeader>,
}

impl StompFrameDecoder {
    pub fn decode(
        &mut self,
        buf: &mut BytesMut,
        version: StompVersion,
    ) -> std::result::Result<Option<StompPacket>, StompParseError> {
        if self.pending.is_none() {
            if buf.is_empty() {
                return Ok(None);
            }

            // Empty EOL heartbeat (`\n` or `\r\n`).
            if buf[0] == b'\n' {
                buf.advance(1);
                return Ok(Some(StompPacket::Heartbeat));
            }
            if buf[0] == b'\r' {
                if buf.len() < 2 {
                    return Ok(None);
                }
                if buf[1] == b'\n' {
                    buf.advance(2);
                    return Ok(Some(StompPacket::Heartbeat));
                }
                return Err(StompParseError::MalformedEol);
            }

            // Parse command line.
            let Some(cmd_lf) = find_byte(buf, 0, b'\n') else {
                if buf.len() > MAX_HEADER_SECTION_BYTES {
                    return Err(StompParseError::HeaderTooLarge);
                }
                return Ok(None);
            };
            if cmd_lf > MAX_HEADER_SECTION_BYTES {
                return Err(StompParseError::HeaderTooLarge);
            }
            let cmd_slice = strip_optional_cr(&buf[..cmd_lf]);
            let cmd_str =
                std::str::from_utf8(cmd_slice).map_err(|_| StompParseError::InvalidUtf8)?;
            let command = StompCommand::parse(cmd_str)
                .ok_or_else(|| StompParseError::UnknownCommand(cmd_str.to_owned()))?;

            let unescape = command.uses_header_escaping(version);
            let mut headers: Vec<(String, String)> = Vec::new();
            let mut pos = cmd_lf + 1;

            // Parse header lines until blank line separator.
            let body_start = loop {
                let Some(lf) = find_byte(buf, pos, b'\n') else {
                    if buf.len() > MAX_HEADER_SECTION_BYTES {
                        return Err(StompParseError::HeaderTooLarge);
                    }
                    return Ok(None);
                };
                if lf > MAX_HEADER_SECTION_BYTES {
                    return Err(StompParseError::HeaderTooLarge);
                }
                let line = strip_optional_cr(&buf[pos..lf]);
                pos = lf + 1;

                if line.is_empty() {
                    break pos;
                }
                if line.contains(&b'\0') {
                    return Err(StompParseError::InvalidHeader(
                        "header line must not contain NUL byte".to_owned(),
                    ));
                }
                if line.contains(&b'\r') {
                    return Err(StompParseError::InvalidHeader(
                        "header line must not contain bare CR byte".to_owned(),
                    ));
                }
                if headers.len() >= MAX_HEADERS {
                    return Err(StompParseError::TooManyHeaders);
                }

                let Some(colon_idx) = line.iter().position(|&b| b == b':') else {
                    let text = String::from_utf8_lossy(line).into_owned();
                    return Err(StompParseError::InvalidHeader(format!(
                        "missing ':' separator in '{text}'"
                    )));
                };

                let raw_key = std::str::from_utf8(&line[..colon_idx])
                    .map_err(|_| StompParseError::InvalidUtf8)?;
                let raw_val = std::str::from_utf8(&line[colon_idx + 1..])
                    .map_err(|_| StompParseError::InvalidUtf8)?;

                let (key, val) = if unescape {
                    (
                        decode_header_value(raw_key, version)?,
                        decode_header_value(raw_val, version)?,
                    )
                } else {
                    (raw_key.to_owned(), raw_val.to_owned())
                };

                if key.is_empty() {
                    return Err(StompParseError::InvalidHeader(
                        "empty header key".to_owned(),
                    ));
                }

                headers.push((key, val));
            };

            // Determine content-length from the first matching header entry.
            let content_length = match headers
                .iter()
                .find(|(k, _)| k == "content-length")
                .map(|(_, v)| v.as_str())
            {
                Some(raw_len) => {
                    if raw_len.is_empty() || !raw_len.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(StompParseError::InvalidContentLength(raw_len.to_owned()));
                    }
                    let parsed = raw_len
                        .parse::<usize>()
                        .map_err(|_| StompParseError::InvalidContentLength(raw_len.to_owned()))?;
                    if parsed > MAX_BODY_BYTES {
                        return Err(StompParseError::BodyTooLarge);
                    }
                    Some(parsed)
                }
                None => None,
            };

            self.pending = Some(PendingStompHeader {
                command,
                headers,
                body_start,
                content_length,
                nul_scan_pos: body_start,
            });
        }

        // Parse body bytes and terminating NUL octet using cached header & scan cursor.
        let pending = self.pending.as_mut().expect("pending header set");
        if let Some(len) = pending.content_length {
            let Some(nul_pos) = pending.body_start.checked_add(len) else {
                self.pending = None;
                return Err(StompParseError::BodyTooLarge);
            };
            let Some(frame_end) = nul_pos.checked_add(1) else {
                self.pending = None;
                return Err(StompParseError::BodyTooLarge);
            };
            if buf.len() < frame_end {
                return Ok(None);
            }
            if buf[nul_pos] != 0x00 {
                self.pending = None;
                return Err(StompParseError::MissingNullTerminator);
            }
            let p = self.pending.take().expect("pending header");
            buf.advance(p.body_start);
            let body = buf.split_to(len).freeze();
            buf.advance(1); // consume terminating NUL
            Ok(Some(StompPacket::Frame(StompFrame {
                command: p.command,
                headers: p.headers,
                body,
            })))
        } else {
            let scan_from = pending.nul_scan_pos.min(buf.len());
            let Some(nul_pos) = find_byte(buf, scan_from, 0x00) else {
                if buf.len().saturating_sub(pending.body_start) > MAX_BODY_BYTES {
                    self.pending = None;
                    return Err(StompParseError::BodyTooLarge);
                }
                pending.nul_scan_pos = buf.len();
                return Ok(None);
            };
            let len = nul_pos - pending.body_start;
            if len > MAX_BODY_BYTES {
                self.pending = None;
                return Err(StompParseError::BodyTooLarge);
            }
            let p = self.pending.take().expect("pending header");
            buf.advance(p.body_start);
            let body = buf.split_to(len).freeze();
            buf.advance(1); // consume terminating NUL
            Ok(Some(StompPacket::Frame(StompFrame {
                command: p.command,
                headers: p.headers,
                body,
            })))
        }
    }
}

/// Parse the next STOMP packet (heartbeat EOL or complete frame) using the negotiated STOMP version.
///
/// Leaves `buf` unmodified and returns `Ok(None)` when more bytes are required.
pub fn parse_frame_with_version(
    buf: &mut BytesMut,
    version: StompVersion,
) -> std::result::Result<Option<StompPacket>, StompParseError> {
    StompFrameDecoder::default().decode(buf, version)
}

/// Returns the wire-encoded/sanitized header key for `command` and `version`.
pub fn wire_header_key(key: &str, command: StompCommand, version: StompVersion) -> String {
    if command.uses_header_escaping(version) {
        encode_header_value(key, version)
    } else {
        sanitize_raw_header(key, true)
    }
}

/// Serialize a STOMP frame into wire bytes with proper version-specific header escaping and
/// `content-length` emission.
pub fn serialize_frame(frame: &StompFrame, version: StompVersion) -> Bytes {
    let escape = frame.command.uses_header_escaping(version);
    let has_content_length = frame.headers.iter().any(|(k, _)| k == "content-length");
    let emit_content_length = !has_content_length
        && (!frame.body.is_empty()
            || matches!(frame.command, StompCommand::Message | StompCommand::Send));

    let est_size = 32 + frame.headers.len() * 32 + frame.body.len();
    let mut out = BytesMut::with_capacity(est_size);

    out.put_slice(frame.command.as_str().as_bytes());
    out.put_u8(b'\n');

    if emit_content_length {
        let len_line = format!("content-length:{}\n", frame.body.len());
        out.put_slice(len_line.as_bytes());
    }

    for (key, value) in &frame.headers {
        if escape {
            let ek = encode_header_value(key, version);
            if ek.is_empty() {
                continue;
            }
            let ev = encode_header_value(value, version);
            out.put_slice(ek.as_bytes());
            out.put_u8(b':');
            out.put_slice(ev.as_bytes());
            out.put_u8(b'\n');
        } else {
            let sk = sanitize_raw_header(key, true);
            if sk.is_empty() {
                continue;
            }
            let sv = sanitize_raw_header(value, false);
            out.put_slice(sk.as_bytes());
            out.put_u8(b':');
            out.put_slice(sv.as_bytes());
            out.put_u8(b'\n');
        }
    }

    out.put_u8(b'\n');
    out.put_slice(&frame.body);
    out.put_u8(0x00);

    out.freeze()
}

fn find_byte(slice: &[u8], start: usize, needle: u8) -> Option<usize> {
    slice
        .get(start..)?
        .iter()
        .position(|&b| b == needle)
        .map(|rel| start + rel)
}

fn strip_optional_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_escape_round_trip_v12_and_v11() {
        let raw = "key:val\\slash\nline2\rcr";
        let enc12 = encode_header_value(raw, StompVersion::V1_2);
        assert_eq!(enc12, r"key\cval\\slash\nline2\rcr");
        assert_eq!(
            decode_header_value(&enc12, StompVersion::V1_2).unwrap(),
            raw
        );

        let raw11 = "a:b\\c\nd";
        let enc11 = encode_header_value(raw11, StompVersion::V1_1);
        assert_eq!(enc11, r"a\cb\\c\nd");
        assert_eq!(
            decode_header_value(&enc11, StompVersion::V1_1).unwrap(),
            raw11
        );

        // Undefined escape must fail in 1.1 and 1.2.
        assert!(matches!(
            decode_header_value(r"\x", StompVersion::V1_2),
            Err(StompParseError::InvalidEscape(_))
        ));
        assert!(matches!(
            decode_header_value(r"\r", StompVersion::V1_1),
            Err(StompParseError::InvalidEscape(_))
        ));
    }

    #[test]
    fn parse_binary_body_with_embedded_nulls_and_crlf_headers() {
        let payload = b"abc\x00def\x00\xffghi";
        let mut raw = BytesMut::new();
        raw.extend_from_slice(b"SEND\r\n");
        raw.extend_from_slice(b"destination:/queue/bin\r\n");
        raw.extend_from_slice(b"x-meta:foo\\cbar\\\\baz\\nline\\rend\r\n");
        raw.extend_from_slice(format!("content-length:{}\r\n", payload.len()).as_bytes());
        raw.extend_from_slice(b"\r\n");
        raw.extend_from_slice(payload);
        raw.put_u8(0x00);

        let packet = parse_frame(&mut raw).unwrap().unwrap();
        assert!(raw.is_empty());
        let StompPacket::Frame(frame) = packet else {
            panic!("expected frame");
        };
        assert_eq!(frame.command, StompCommand::Send);
        assert_eq!(frame.header("destination"), Some("/queue/bin"));
        assert_eq!(frame.header("x-meta"), Some("foo:bar\\baz\nline\rend"));
        assert_eq!(frame.body.as_ref(), payload);
    }

    #[test]
    fn parse_nul_terminated_body_and_heartbeats() {
        let mut raw = BytesMut::from(&b"\n\r\nSEND\ndestination:/queue/a\n\nhello world\x00\n"[..]);

        assert_eq!(parse_frame(&mut raw).unwrap(), Some(StompPacket::Heartbeat));
        assert_eq!(parse_frame(&mut raw).unwrap(), Some(StompPacket::Heartbeat));

        let Some(StompPacket::Frame(frame)) = parse_frame(&mut raw).unwrap() else {
            panic!("expected SEND frame");
        };
        assert_eq!(frame.command, StompCommand::Send);
        assert_eq!(frame.header("destination"), Some("/queue/a"));
        assert_eq!(frame.body.as_ref(), b"hello world");

        assert_eq!(parse_frame(&mut raw).unwrap(), Some(StompPacket::Heartbeat));
        assert!(raw.is_empty());
    }

    #[test]
    fn incomplete_frame_does_not_advance_buffer() {
        let mut raw = BytesMut::from(&b"SEND\ndestination:/queue/a\ncontent-length:10\n\n12345"[..]);
        let orig = raw.clone();
        assert_eq!(parse_frame(&mut raw).unwrap(), None);
        assert_eq!(raw, orig);

        raw.extend_from_slice(b"67890\x00");
        let Some(StompPacket::Frame(frame)) = parse_frame(&mut raw).unwrap() else {
            panic!("expected complete frame");
        };
        assert_eq!(frame.body.as_ref(), b"1234567890");
        assert!(raw.is_empty());
    }

    #[test]
    fn serialize_and_reparse_message_frame() {
        let binary = Bytes::from_static(b"\x00\x01binary\x00payload");
        let frame = StompFrame::new(StompCommand::Message)
            .with_header("subscription", "sub-1")
            .with_header("message-id", "msg-1")
            .with_header("destination", "/queue/test")
            .with_header("x-custom", "a:b\\c\nd\re")
            .with_body(binary.clone());

        let wire = serialize_frame(&frame, StompVersion::V1_2);
        let mut buf = BytesMut::from(wire.as_ref());
        let Some(StompPacket::Frame(decoded)) = parse_frame(&mut buf).unwrap() else {
            panic!("expected decoded MESSAGE frame");
        };
        assert_eq!(decoded.command, StompCommand::Message);
        assert_eq!(decoded.header("subscription"), Some("sub-1"));
        assert_eq!(decoded.header("x-custom"), Some("a:b\\c\nd\re"));
        assert_eq!(
            decoded.header("content-length"),
            Some(binary.len().to_string().as_str())
        );
        assert_eq!(decoded.body, binary);
    }

    #[test]
    fn negotiate_highest_version() {
        assert_eq!(StompVersion::negotiate(None).unwrap(), StompVersion::V1_0);
        assert_eq!(
            StompVersion::negotiate(Some("1.0,1.1,1.2")).unwrap(),
            StompVersion::V1_2
        );
        assert_eq!(
            StompVersion::negotiate(Some("1.0,1.1")).unwrap(),
            StompVersion::V1_1
        );
        assert!(StompVersion::negotiate(Some("2.0,3.0")).is_err());
    }

    #[test]
    fn repeated_headers_first_entry_wins() {
        let mut raw = BytesMut::from(&b"SEND\ndestination:/queue/first\ndestination:/queue/second\n\nhi\x00"[..]);
        let Some(StompPacket::Frame(frame)) = parse_frame(&mut raw).unwrap() else {
            panic!("expected frame");
        };
        assert_eq!(frame.header("destination"), Some("/queue/first"));
    }

    #[test]
    fn incremental_decoder_handles_fragmented_nul_and_pipelined_frames() {
        let mut decoder = StompFrameDecoder::default();
        let mut buf = BytesMut::new();
        let wire = b"\nSEND\ndestination:/queue/chunked\n\nhello-fragmented-world\x00\r\nSEND\ndestination:/queue/cl\ncontent-length:4\n\nab\x00d\x00";

        let mut packets = Vec::new();
        for chunk in wire.chunks(3) {
            buf.extend_from_slice(chunk);
            while let Some(pkt) = decoder.decode(&mut buf, StompVersion::V1_2).unwrap() {
                packets.push(pkt);
            }
        }
        assert!(buf.is_empty());
        assert_eq!(packets.len(), 4);
        assert_eq!(packets[0], StompPacket::Heartbeat);
        match &packets[1] {
            StompPacket::Frame(f) => {
                assert_eq!(f.header("destination"), Some("/queue/chunked"));
                assert_eq!(f.body.as_ref(), b"hello-fragmented-world");
            }
            other => panic!("expected first frame, got {other:?}"),
        }
        assert_eq!(packets[2], StompPacket::Heartbeat);
        match &packets[3] {
            StompPacket::Frame(f) => {
                assert_eq!(f.header("destination"), Some("/queue/cl"));
                assert_eq!(f.body.as_ref(), b"ab\x00d");
            }
            other => panic!("expected second frame, got {other:?}"),
        }
    }

    #[test]
    fn serialize_frame_sanitizes_stomp10_and_non_escaped_headers_against_frame_injection() {
        let injected = StompFrame::new(StompCommand::Message)
            .with_header("subscription", "sub-1")
            .with_header("message-id", "m1")
            .with_header("destination", "/queue/test")
            .with_header("x-evil", "ok\n\nMESSAGE\ndestination:/queue/pwned\n\nforged\x00")
            .with_body(Bytes::from_static(b"real-body"));

        let wire = serialize_frame(&injected, StompVersion::V1_0);
        let mut buf = BytesMut::from(wire.as_ref());
        let Some(StompPacket::Frame(decoded)) = parse_frame_with_version(&mut buf, StompVersion::V1_0).unwrap() else {
            panic!("expected single MESSAGE frame");
        };
        assert!(
            buf.is_empty(),
            "STOMP 1.0 header value must not inject trailing frames, leftover bytes: {:?}",
            buf
        );
        assert_eq!(decoded.body.as_ref(), b"real-body");
        let val = decoded.header("x-evil").unwrap();
        assert!(!val.contains('\n') && !val.contains('\r') && !val.contains('\0'));

        // CONNECTED frame in STOMP 1.2 also skips escaping per spec; raw CR/LF/NUL must still be stripped.
        let connected = StompFrame::new(StompCommand::Connected)
            .with_header("version", "1.2")
            .with_header("server", "rustmq\nforged:yes\r\x00");
        let wire_conn = serialize_frame(&connected, StompVersion::V1_2);
        let mut buf_conn = BytesMut::from(wire_conn.as_ref());
        let Some(StompPacket::Frame(dec_conn)) = parse_frame_with_version(&mut buf_conn, StompVersion::V1_2).unwrap() else {
            panic!("expected CONNECTED frame");
        };
        assert!(buf_conn.is_empty());
        assert_eq!(dec_conn.header("forged"), None);
    }

    #[test]
    fn decoder_rejects_nul_and_bare_cr_in_command_or_headers() {
        // Raw NUL inside a STOMP 1.2 header key must be rejected instead of accepted as UTF-8.
        let mut raw_nul_key =
            BytesMut::from(&b"SEND\ndestination:/queue/a\ncontent-length\x00:0\n\nhi\x00"[..]);
        assert!(
            matches!(
                parse_frame_with_version(&mut raw_nul_key, StompVersion::V1_2),
                Err(StompParseError::InvalidHeader(_))
            ),
            "NUL byte inside header key must be rejected"
        );

        // Raw NUL inside a header value must also be rejected.
        let mut raw_nul_val =
            BytesMut::from(&b"SEND\ndestination:/queue/a\nx-foo:a\x00b\n\nhi\x00"[..]);
        assert!(
            matches!(
                parse_frame_with_version(&mut raw_nul_val, StompVersion::V1_2),
                Err(StompParseError::InvalidHeader(_))
            ),
            "NUL byte inside header value must be rejected"
        );

        // Bare CR inside a header line (not immediately before LF) must be rejected.
        let mut raw_bare_cr =
            BytesMut::from(&b"SEND\ndestination:/queue/a\ncontent-length\r:0\n\nhi\x00"[..]);
        assert!(
            matches!(
                parse_frame_with_version(&mut raw_bare_cr, StompVersion::V1_2),
                Err(StompParseError::InvalidHeader(_))
            ),
            "bare CR inside header line must be rejected"
        );
    }

    #[test]
    fn serialize_frame_drops_empty_sanitized_header_keys() {
        for (version, bad_key) in [
            (StompVersion::V1_2, "\0"),
            (StompVersion::V1_1, "\r"),
            (StompVersion::V1_0, ":"),
        ] {
            let frame = StompFrame::new(StompCommand::Message)
                .with_header("subscription", "s1")
                .with_header("message-id", "m1")
                .with_header("destination", "/queue/q")
                .with_header(bad_key, "poison")
                .with_body(Bytes::from_static(b"ok"));
            let wire = serialize_frame(&frame, version);
            let mut buf = BytesMut::from(wire.as_ref());
            let decoded = parse_frame_with_version(&mut buf, version)
                .expect("serialized frame with bad custom key must still be valid STOMP");
            assert!(matches!(decoded, Some(StompPacket::Frame(_))));
            assert!(buf.is_empty());
        }
    }
}

//! Full MQTT 3.1 (level 3), MQTT 3.1.1 (level 4), and MQTT 5.0 (level 5) binary wire codec.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum legal value for an MQTT Variable Byte Integer (`268_435_455`, 4 bytes).
pub const MAX_VARINT: u32 = 268_435_455;

/// Defensive maximum MQTT control packet remaining length (64 MiB).
pub const MAX_PACKET_REMAINING_LEN: usize = 64 * 1024 * 1024;
/// Maximum MQTT 5.0 User Property pairs permitted in a single control packet.
pub const MAX_USER_PROPERTIES: usize = 256;
/// Maximum topic filters permitted in a single `SUBSCRIBE` or `UNSUBSCRIBE` packet.
pub const MAX_SUBSCRIPTION_FILTERS: usize = 1024;

// Control packet type nibbles (high 4 bits of fixed header byte 0).
pub const PACKET_CONNECT: u8 = 1;
pub const PACKET_CONNACK: u8 = 2;
pub const PACKET_PUBLISH: u8 = 3;
pub const PACKET_PUBACK: u8 = 4;
pub const PACKET_PUBREC: u8 = 5;
pub const PACKET_PUBREL: u8 = 6;
pub const PACKET_PUBCOMP: u8 = 7;
pub const PACKET_SUBSCRIBE: u8 = 8;
pub const PACKET_SUBACK: u8 = 9;
pub const PACKET_UNSUBSCRIBE: u8 = 10;
pub const PACKET_UNSUBACK: u8 = 11;
pub const PACKET_PINGREQ: u8 = 12;
pub const PACKET_PINGRESP: u8 = 13;
pub const PACKET_DISCONNECT: u8 = 14;

/// MQTT 3.1 / 3.1.1 CONNACK return codes.
pub mod connack_v3 {
    pub const ACCEPTED: u8 = 0x00;
    pub const UNACCEPTABLE_PROTOCOL_VERSION: u8 = 0x01;
    pub const IDENTIFIER_REJECTED: u8 = 0x02;
    pub const SERVER_UNAVAILABLE: u8 = 0x03;
    pub const BAD_USERNAME_OR_PASSWORD: u8 = 0x04;
    pub const NOT_AUTHORIZED: u8 = 0x05;
}

/// MQTT 5.0 Reason Codes used across CONNACK, PUBACK/REC/REL/COMP, SUBACK, UNSUBACK, DISCONNECT.
pub mod reason_v5 {
    pub const SUCCESS: u8 = 0x00;
    pub const NORMAL_DISCONNECTION: u8 = 0x00;
    pub const DISCONNECT_WITH_WILL_MESSAGE: u8 = 0x04;
    pub const NO_MATCHING_SUBSCRIBERS: u8 = 0x10;
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
    pub const UNSPECIFIED_ERROR: u8 = 0x80;
    pub const MALFORMED_PACKET: u8 = 0x81;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const IMPLEMENTATION_SPECIFIC_ERROR: u8 = 0x83;
    pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 0x84;
    pub const CLIENT_IDENTIFIER_NOT_VALID: u8 = 0x85;
    pub const BAD_USER_NAME_OR_PASSWORD: u8 = 0x86;
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const SERVER_UNAVAILABLE: u8 = 0x88;
    pub const SERVER_BUSY: u8 = 0x89;
    pub const BANNED: u8 = 0x8A;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
    pub const BAD_AUTHENTICATION_METHOD: u8 = 0x8C;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_FILTER_INVALID: u8 = 0x8F;
    pub const TOPIC_NAME_INVALID: u8 = 0x90;
    pub const PACKET_IDENTIFIER_IN_USE: u8 = 0x91;
    pub const PACKET_IDENTIFIER_NOT_FOUND: u8 = 0x92;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const ADMINISTRATIVE_ACTION: u8 = 0x98;
    pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
    pub const SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0x9E;
}

/// SUBACK failure code shared by MQTT 3.1.1 (Failure) and MQTT 5.0 (Unspecified error).
pub const SUBACK_FAILURE: u8 = 0x80;

/// MQTT 5.0 Property Identifiers (§2.2.2.2).
pub mod prop_id {
    pub const PAYLOAD_FORMAT_INDICATOR: u32 = 0x01;
    pub const MESSAGE_EXPIRY_INTERVAL: u32 = 0x02;
    pub const CONTENT_TYPE: u32 = 0x03;
    pub const RESPONSE_TOPIC: u32 = 0x08;
    pub const CORRELATION_DATA: u32 = 0x09;
    pub const SUBSCRIPTION_IDENTIFIER: u32 = 0x0B;
    pub const SESSION_EXPIRY_INTERVAL: u32 = 0x11;
    pub const ASSIGNED_CLIENT_IDENTIFIER: u32 = 0x12;
    pub const SERVER_KEEP_ALIVE: u32 = 0x13;
    pub const AUTHENTICATION_METHOD: u32 = 0x15;
    pub const AUTHENTICATION_DATA: u32 = 0x16;
    pub const REQUEST_PROBLEM_INFORMATION: u32 = 0x17;
    pub const WILL_DELAY_INTERVAL: u32 = 0x18;
    pub const REQUEST_RESPONSE_INFORMATION: u32 = 0x19;
    pub const RESPONSE_INFORMATION: u32 = 0x1A;
    pub const SERVER_REFERENCE: u32 = 0x1C;
    pub const REASON_STRING: u32 = 0x1F;
    pub const RECEIVE_MAXIMUM: u32 = 0x21;
    pub const TOPIC_ALIAS_MAXIMUM: u32 = 0x22;
    pub const TOPIC_ALIAS: u32 = 0x23;
    pub const MAXIMUM_QOS: u32 = 0x24;
    pub const RETAIN_AVAILABLE: u32 = 0x25;
    pub const USER_PROPERTY: u32 = 0x26;
    pub const MAXIMUM_PACKET_SIZE: u32 = 0x27;
    pub const WILDCARD_SUBSCRIPTION_AVAILABLE: u32 = 0x28;
    pub const SUBSCRIPTION_IDENTIFIER_AVAILABLE: u32 = 0x29;
    pub const SHARED_SUBSCRIPTION_AVAILABLE: u32 = 0x2A;
}

/// Supported MQTT protocol revisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProtocolVersion {
    /// Legacy MQTT 3.1 (`"MQIsdp"`, protocol level 3).
    V31,
    /// MQTT 3.1.1 (`"MQTT"`, protocol level 4).
    V311,
    /// MQTT 5.0 (`"MQTT"`, protocol level 5).
    V5,
}

impl ProtocolVersion {
    pub fn is_v5(self) -> bool {
        matches!(self, Self::V5)
    }

    pub fn protocol_name(self) -> &'static str {
        match self {
            Self::V31 => "MQIsdp",
            Self::V311 | Self::V5 => "MQTT",
        }
    }

    pub fn protocol_level(self) -> u8 {
        match self {
            Self::V31 => 3,
            Self::V311 => 4,
            Self::V5 => 5,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::V31 => "MQTT 3.1",
            Self::V311 => "MQTT 3.1.1",
            Self::V5 => "MQTT 5.0",
        }
    }
}

/// MQTT Quality of Service level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum QoS {
    #[default]
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
}

impl QoS {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            2 => Ok(Self::ExactlyOnce),
            other => Err(RustMqError::Protocol(format!("invalid MQTT QoS: {other}"))),
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Typed MQTT 5.0 property collection covering all standard MQTT 5.0 properties.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MqttProperties {
    pub payload_format_indicator: Option<u8>,
    pub message_expiry_interval: Option<u32>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub subscription_identifiers: Vec<u32>,
    pub session_expiry_interval: Option<u32>,
    pub assigned_client_identifier: Option<String>,
    pub server_keep_alive: Option<u16>,
    pub authentication_method: Option<String>,
    pub authentication_data: Option<Bytes>,
    pub request_problem_information: Option<u8>,
    pub will_delay_interval: Option<u32>,
    pub request_response_information: Option<u8>,
    pub response_information: Option<String>,
    pub server_reference: Option<String>,
    pub reason_string: Option<String>,
    pub receive_maximum: Option<u16>,
    pub topic_alias_maximum: Option<u16>,
    pub topic_alias: Option<u16>,
    pub maximum_qos: Option<u8>,
    pub retain_available: Option<u8>,
    pub user_properties: Vec<(String, String)>,
    pub maximum_packet_size: Option<u32>,
    pub wildcard_subscription_available: Option<u8>,
    pub subscription_identifier_available: Option<u8>,
    pub shared_subscription_available: Option<u8>,
}

/// Control packet context used to enforce MQTT 5.0 §2.2.2.2 per-packet property allowlists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropertyContext {
    Connect,
    ConnAck,
    Will,
    Publish,
    PubAckLike,
    Subscribe,
    SubAck,
    Unsubscribe,
    UnsubAck,
    Disconnect,
}

impl PropertyContext {
    fn allows_property(self, id: u32) -> bool {
        use prop_id::*;
        match self {
            Self::Connect => matches!(
                id,
                SESSION_EXPIRY_INTERVAL
                    | RECEIVE_MAXIMUM
                    | MAXIMUM_PACKET_SIZE
                    | TOPIC_ALIAS_MAXIMUM
                    | REQUEST_RESPONSE_INFORMATION
                    | REQUEST_PROBLEM_INFORMATION
                    | USER_PROPERTY
                    | AUTHENTICATION_METHOD
                    | AUTHENTICATION_DATA
            ),
            Self::ConnAck => matches!(
                id,
                SESSION_EXPIRY_INTERVAL
                    | RECEIVE_MAXIMUM
                    | MAXIMUM_QOS
                    | RETAIN_AVAILABLE
                    | MAXIMUM_PACKET_SIZE
                    | ASSIGNED_CLIENT_IDENTIFIER
                    | TOPIC_ALIAS_MAXIMUM
                    | REASON_STRING
                    | USER_PROPERTY
                    | WILDCARD_SUBSCRIPTION_AVAILABLE
                    | SUBSCRIPTION_IDENTIFIER_AVAILABLE
                    | SHARED_SUBSCRIPTION_AVAILABLE
                    | SERVER_KEEP_ALIVE
                    | RESPONSE_INFORMATION
                    | SERVER_REFERENCE
                    | AUTHENTICATION_METHOD
                    | AUTHENTICATION_DATA
            ),
            Self::Will => matches!(
                id,
                WILL_DELAY_INTERVAL
                    | PAYLOAD_FORMAT_INDICATOR
                    | MESSAGE_EXPIRY_INTERVAL
                    | CONTENT_TYPE
                    | RESPONSE_TOPIC
                    | CORRELATION_DATA
                    | USER_PROPERTY
            ),
            Self::Publish => matches!(
                id,
                PAYLOAD_FORMAT_INDICATOR
                    | MESSAGE_EXPIRY_INTERVAL
                    | TOPIC_ALIAS
                    | RESPONSE_TOPIC
                    | CORRELATION_DATA
                    | USER_PROPERTY
                    | SUBSCRIPTION_IDENTIFIER
                    | CONTENT_TYPE
            ),
            Self::PubAckLike | Self::SubAck | Self::UnsubAck => {
                matches!(id, REASON_STRING | USER_PROPERTY)
            }
            Self::Subscribe => matches!(id, SUBSCRIPTION_IDENTIFIER | USER_PROPERTY),
            Self::Unsubscribe => matches!(id, USER_PROPERTY),
            Self::Disconnect => matches!(
                id,
                SESSION_EXPIRY_INTERVAL | REASON_STRING | USER_PROPERTY | SERVER_REFERENCE
            ),
        }
    }
}

impl MqttProperties {
    /// Approximate heap byte footprint of variable-length property values (for quota accounting).
    pub fn estimated_bytes(&self) -> usize {
        let mut total = 0usize;
        if let Some(ref s) = self.content_type {
            total = total.saturating_add(s.len());
        }
        if let Some(ref s) = self.response_topic {
            total = total.saturating_add(s.len());
        }
        if let Some(ref b) = self.correlation_data {
            total = total.saturating_add(b.len());
        }
        if let Some(ref s) = self.assigned_client_identifier {
            total = total.saturating_add(s.len());
        }
        if let Some(ref s) = self.authentication_method {
            total = total.saturating_add(s.len());
        }
        if let Some(ref b) = self.authentication_data {
            total = total.saturating_add(b.len());
        }
        if let Some(ref s) = self.response_information {
            total = total.saturating_add(s.len());
        }
        if let Some(ref s) = self.server_reference {
            total = total.saturating_add(s.len());
        }
        if let Some(ref s) = self.reason_string {
            total = total.saturating_add(s.len());
        }
        for (k, v) in &self.user_properties {
            total = total
                .saturating_add(k.len())
                .saturating_add(v.len());
        }
        total = total.saturating_add(self.subscription_identifiers.len() * 4);
        total
    }

    /// Returns a copy containing only properties valid to persist and re-deliver on a retained
    /// `PUBLISH` (strips `topic_alias`, `subscription_identifiers`, `will_delay_interval`, etc.).
    pub fn sanitized_for_retain(&self) -> Self {
        Self {
            payload_format_indicator: self.payload_format_indicator,
            message_expiry_interval: self.message_expiry_interval,
            content_type: self.content_type.clone(),
            response_topic: self.response_topic.clone(),
            correlation_data: self.correlation_data.clone(),
            user_properties: self.user_properties.clone(),
            ..Self::default()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.payload_format_indicator.is_none()
            && self.message_expiry_interval.is_none()
            && self.content_type.is_none()
            && self.response_topic.is_none()
            && self.correlation_data.is_none()
            && self.subscription_identifiers.is_empty()
            && self.session_expiry_interval.is_none()
            && self.assigned_client_identifier.is_none()
            && self.server_keep_alive.is_none()
            && self.authentication_method.is_none()
            && self.authentication_data.is_none()
            && self.request_problem_information.is_none()
            && self.will_delay_interval.is_none()
            && self.request_response_information.is_none()
            && self.response_information.is_none()
            && self.server_reference.is_none()
            && self.reason_string.is_none()
            && self.receive_maximum.is_none()
            && self.topic_alias_maximum.is_none()
            && self.topic_alias.is_none()
            && self.maximum_qos.is_none()
            && self.retain_available.is_none()
            && self.user_properties.is_empty()
            && self.maximum_packet_size.is_none()
            && self.wildcard_subscription_available.is_none()
            && self.subscription_identifier_available.is_none()
            && self.shared_subscription_available.is_none()
    }

    pub fn encode(&self, dst: &mut BytesMut) -> Result<()> {
        if self.is_empty() {
            dst.put_u8(0x00);
            return Ok(());
        }

        let mut body = BytesMut::new();
        if let Some(v) = self.payload_format_indicator {
            encode_varint(prop_id::PAYLOAD_FORMAT_INDICATOR, &mut body)?;
            body.put_u8(v);
        }
        if let Some(v) = self.message_expiry_interval {
            encode_varint(prop_id::MESSAGE_EXPIRY_INTERVAL, &mut body)?;
            body.put_u32(v);
        }
        if let Some(ref s) = self.content_type {
            encode_varint(prop_id::CONTENT_TYPE, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(ref s) = self.response_topic {
            encode_varint(prop_id::RESPONSE_TOPIC, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(ref b) = self.correlation_data {
            encode_varint(prop_id::CORRELATION_DATA, &mut body)?;
            encode_binary_data(b, &mut body)?;
        }
        for &sub_id in &self.subscription_identifiers {
            if sub_id == 0 || sub_id > MAX_VARINT {
                return Err(RustMqError::Protocol(format!(
                    "invalid MQTT 5.0 subscription identifier: {sub_id}"
                )));
            }
            encode_varint(prop_id::SUBSCRIPTION_IDENTIFIER, &mut body)?;
            encode_varint(sub_id, &mut body)?;
        }
        if let Some(v) = self.session_expiry_interval {
            encode_varint(prop_id::SESSION_EXPIRY_INTERVAL, &mut body)?;
            body.put_u32(v);
        }
        if let Some(ref s) = self.assigned_client_identifier {
            encode_varint(prop_id::ASSIGNED_CLIENT_IDENTIFIER, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(v) = self.server_keep_alive {
            encode_varint(prop_id::SERVER_KEEP_ALIVE, &mut body)?;
            body.put_u16(v);
        }
        if let Some(ref s) = self.authentication_method {
            encode_varint(prop_id::AUTHENTICATION_METHOD, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(ref b) = self.authentication_data {
            encode_varint(prop_id::AUTHENTICATION_DATA, &mut body)?;
            encode_binary_data(b, &mut body)?;
        }
        if let Some(v) = self.request_problem_information {
            encode_varint(prop_id::REQUEST_PROBLEM_INFORMATION, &mut body)?;
            body.put_u8(v);
        }
        if let Some(v) = self.will_delay_interval {
            encode_varint(prop_id::WILL_DELAY_INTERVAL, &mut body)?;
            body.put_u32(v);
        }
        if let Some(v) = self.request_response_information {
            encode_varint(prop_id::REQUEST_RESPONSE_INFORMATION, &mut body)?;
            body.put_u8(v);
        }
        if let Some(ref s) = self.response_information {
            encode_varint(prop_id::RESPONSE_INFORMATION, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(ref s) = self.server_reference {
            encode_varint(prop_id::SERVER_REFERENCE, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(ref s) = self.reason_string {
            encode_varint(prop_id::REASON_STRING, &mut body)?;
            encode_utf8_string(s, &mut body)?;
        }
        if let Some(v) = self.receive_maximum {
            encode_varint(prop_id::RECEIVE_MAXIMUM, &mut body)?;
            body.put_u16(v);
        }
        if let Some(v) = self.topic_alias_maximum {
            encode_varint(prop_id::TOPIC_ALIAS_MAXIMUM, &mut body)?;
            body.put_u16(v);
        }
        if let Some(v) = self.topic_alias {
            encode_varint(prop_id::TOPIC_ALIAS, &mut body)?;
            body.put_u16(v);
        }
        if let Some(v) = self.maximum_qos {
            encode_varint(prop_id::MAXIMUM_QOS, &mut body)?;
            body.put_u8(v);
        }
        if let Some(v) = self.retain_available {
            encode_varint(prop_id::RETAIN_AVAILABLE, &mut body)?;
            body.put_u8(v);
        }
        for (k, v) in &self.user_properties {
            encode_varint(prop_id::USER_PROPERTY, &mut body)?;
            encode_utf8_string(k, &mut body)?;
            encode_utf8_string(v, &mut body)?;
        }
        if let Some(v) = self.maximum_packet_size {
            encode_varint(prop_id::MAXIMUM_PACKET_SIZE, &mut body)?;
            body.put_u32(v);
        }
        if let Some(v) = self.wildcard_subscription_available {
            encode_varint(prop_id::WILDCARD_SUBSCRIPTION_AVAILABLE, &mut body)?;
            body.put_u8(v);
        }
        if let Some(v) = self.subscription_identifier_available {
            encode_varint(prop_id::SUBSCRIPTION_IDENTIFIER_AVAILABLE, &mut body)?;
            body.put_u8(v);
        }
        if let Some(v) = self.shared_subscription_available {
            encode_varint(prop_id::SHARED_SUBSCRIPTION_AVAILABLE, &mut body)?;
            body.put_u8(v);
        }

        let prop_len = u32::try_from(body.len())
            .map_err(|_| RustMqError::Protocol("MQTT 5.0 properties exceed u32".into()))?;
        encode_varint(prop_len, dst)?;
        dst.extend_from_slice(&body);
        Ok(())
    }

    pub fn decode(cur: &mut &[u8]) -> Result<Self> {
        Self::decode_inner(cur, None)
    }

    /// Decodes MQTT 5.0 properties enforcing the per-packet allowlist and semantic constraints
    /// mandated by MQTT 5.0 §2.2.2.2 / §3.x.
    pub fn decode_for(cur: &mut &[u8], ctx: PropertyContext) -> Result<Self> {
        Self::decode_inner(cur, Some(ctx))
    }

    fn decode_inner(cur: &mut &[u8], ctx: Option<PropertyContext>) -> Result<Self> {
        let prop_len = decode_varint(cur)? as usize;
        if cur.len() < prop_len {
            return Err(RustMqError::Protocol(format!(
                "MQTT 5.0 properties truncated: need {prop_len} bytes, have {}",
                cur.len()
            )));
        }
        let mut slice = &cur[..prop_len];
        *cur = &cur[prop_len..];

        fn set_once<T>(slot: &mut Option<T>, val: T, name: &str) -> Result<()> {
            if slot.is_some() {
                return Err(RustMqError::Protocol(format!(
                    "duplicate MQTT 5.0 property '{name}'"
                )));
            }
            *slot = Some(val);
            Ok(())
        }

        fn read_bool_flag(slice: &mut &[u8], name: &str) -> Result<u8> {
            let v = read_u8(slice)?;
            if v > 1 {
                return Err(RustMqError::Protocol(format!(
                    "MQTT 5.0 property '{name}' must be 0 or 1, got {v}"
                )));
            }
            Ok(v)
        }

        let mut props = Self::default();
        while !slice.is_empty() {
            let id = decode_varint(&mut slice)?;
            if let Some(context) = ctx
                && !context.allows_property(id)
            {
                return Err(RustMqError::Protocol(format!(
                    "MQTT 5.0 property 0x{id:02X} is not allowed in {context:?}"
                )));
            }
            match id {
                prop_id::PAYLOAD_FORMAT_INDICATOR => {
                    let v = read_bool_flag(&mut slice, "Payload Format Indicator")?;
                    set_once(&mut props.payload_format_indicator, v, "Payload Format Indicator")?;
                }
                prop_id::MESSAGE_EXPIRY_INTERVAL => {
                    let v = read_u32(&mut slice)?;
                    set_once(&mut props.message_expiry_interval, v, "Message Expiry Interval")?;
                }
                prop_id::CONTENT_TYPE => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.content_type, v, "Content Type")?;
                }
                prop_id::RESPONSE_TOPIC => {
                    let v = decode_utf8_string(&mut slice)?;
                    // MQTT 5.0 §3.3.2.3.5: Response Topic MUST NOT contain wildcard characters.
                    if v.contains('+') || v.contains('#') {
                        return Err(RustMqError::Protocol(format!(
                            "MQTT 5.0 Response Topic must not contain wildcards: {v:?}"
                        )));
                    }
                    set_once(&mut props.response_topic, v, "Response Topic")?;
                }
                prop_id::CORRELATION_DATA => {
                    let v = decode_binary_data(&mut slice)?;
                    set_once(&mut props.correlation_data, v, "Correlation Data")?;
                }
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let sub_id = decode_varint(&mut slice)?;
                    if sub_id == 0 {
                        return Err(RustMqError::Protocol(
                            "MQTT 5.0 subscription identifier must not be 0".into(),
                        ));
                    }
                    // MQTT 5.0 §3.8.2.1.2: SUBSCRIBE MUST NOT contain multiple Subscription Identifiers.
                    if ctx == Some(PropertyContext::Subscribe)
                        && !props.subscription_identifiers.is_empty()
                    {
                        return Err(RustMqError::Protocol(
                            "MQTT 5.0 SUBSCRIBE must not contain multiple subscription identifiers"
                                .into(),
                        ));
                    }
                    props.subscription_identifiers.push(sub_id);
                }
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    let v = read_u32(&mut slice)?;
                    set_once(&mut props.session_expiry_interval, v, "Session Expiry Interval")?;
                }
                prop_id::ASSIGNED_CLIENT_IDENTIFIER => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.assigned_client_identifier, v, "Assigned Client Identifier")?;
                }
                prop_id::SERVER_KEEP_ALIVE => {
                    let v = read_u16(&mut slice)?;
                    set_once(&mut props.server_keep_alive, v, "Server Keep Alive")?;
                }
                prop_id::AUTHENTICATION_METHOD => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.authentication_method, v, "Authentication Method")?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let v = decode_binary_data(&mut slice)?;
                    set_once(&mut props.authentication_data, v, "Authentication Data")?;
                }
                prop_id::REQUEST_PROBLEM_INFORMATION => {
                    let v = read_bool_flag(&mut slice, "Request Problem Information")?;
                    set_once(
                        &mut props.request_problem_information,
                        v,
                        "Request Problem Information",
                    )?;
                }
                prop_id::WILL_DELAY_INTERVAL => {
                    let v = read_u32(&mut slice)?;
                    set_once(&mut props.will_delay_interval, v, "Will Delay Interval")?;
                }
                prop_id::REQUEST_RESPONSE_INFORMATION => {
                    let v = read_bool_flag(&mut slice, "Request Response Information")?;
                    set_once(
                        &mut props.request_response_information,
                        v,
                        "Request Response Information",
                    )?;
                }
                prop_id::RESPONSE_INFORMATION => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.response_information, v, "Response Information")?;
                }
                prop_id::SERVER_REFERENCE => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.server_reference, v, "Server Reference")?;
                }
                prop_id::REASON_STRING => {
                    let v = decode_utf8_string(&mut slice)?;
                    set_once(&mut props.reason_string, v, "Reason String")?;
                }
                prop_id::RECEIVE_MAXIMUM => {
                    let val = read_u16(&mut slice)?;
                    if val == 0 {
                        return Err(RustMqError::Protocol(
                            "MQTT 5.0 Receive Maximum must not be 0".into(),
                        ));
                    }
                    set_once(&mut props.receive_maximum, val, "Receive Maximum")?;
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => {
                    let v = read_u16(&mut slice)?;
                    set_once(&mut props.topic_alias_maximum, v, "Topic Alias Maximum")?;
                }
                prop_id::TOPIC_ALIAS => {
                    let val = read_u16(&mut slice)?;
                    if val == 0 {
                        return Err(RustMqError::Protocol(
                            "MQTT 5.0 Topic Alias must not be 0".into(),
                        ));
                    }
                    set_once(&mut props.topic_alias, val, "Topic Alias")?;
                }
                prop_id::MAXIMUM_QOS => {
                    let v = read_bool_flag(&mut slice, "Maximum QoS")?;
                    set_once(&mut props.maximum_qos, v, "Maximum QoS")?;
                }
                prop_id::RETAIN_AVAILABLE => {
                    let v = read_bool_flag(&mut slice, "Retain Available")?;
                    set_once(&mut props.retain_available, v, "Retain Available")?;
                }
                prop_id::USER_PROPERTY => {
                    if props.user_properties.len() >= MAX_USER_PROPERTIES {
                        return Err(RustMqError::Protocol(format!(
                            "MQTT 5.0 user properties exceed maximum of {MAX_USER_PROPERTIES}"
                        )));
                    }
                    let key = decode_utf8_string(&mut slice)?;
                    let val = decode_utf8_string(&mut slice)?;
                    props.user_properties.push((key, val));
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    let val = read_u32(&mut slice)?;
                    if val == 0 {
                        return Err(RustMqError::Protocol(
                            "MQTT 5.0 Maximum Packet Size must not be 0".into(),
                        ));
                    }
                    set_once(&mut props.maximum_packet_size, val, "Maximum Packet Size")?;
                }
                prop_id::WILDCARD_SUBSCRIPTION_AVAILABLE => {
                    let v = read_bool_flag(&mut slice, "Wildcard Subscription Available")?;
                    set_once(
                        &mut props.wildcard_subscription_available,
                        v,
                        "Wildcard Subscription Available",
                    )?;
                }
                prop_id::SUBSCRIPTION_IDENTIFIER_AVAILABLE => {
                    let v = read_bool_flag(&mut slice, "Subscription Identifier Available")?;
                    set_once(
                        &mut props.subscription_identifier_available,
                        v,
                        "Subscription Identifier Available",
                    )?;
                }
                prop_id::SHARED_SUBSCRIPTION_AVAILABLE => {
                    let v = read_bool_flag(&mut slice, "Shared Subscription Available")?;
                    set_once(
                        &mut props.shared_subscription_available,
                        v,
                        "Shared Subscription Available",
                    )?;
                }
                other => {
                    return Err(RustMqError::Protocol(format!(
                        "unknown MQTT 5.0 property identifier: 0x{other:02X}"
                    )));
                }
            }
        }
        // MQTT 5.0 §3.1.2.11.10: Authentication Data without Authentication Method is a Protocol Error.
        if props.authentication_data.is_some() && props.authentication_method.is_none() {
            return Err(RustMqError::Protocol(
                "MQTT 5.0 Authentication Data present without Authentication Method".into(),
            ));
        }
        Ok(props)
    }
}

/// Last Will and Testament payload inside `CONNECT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastWill {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    /// MQTT 5.0 Will Properties (empty for v3.1/v3.1.1).
    pub properties: MqttProperties,
}

/// MQTT `CONNECT` (1) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectPacket {
    pub version: ProtocolVersion,
    /// Clean Session (v3.1/v3.1.1) or Clean Start (v5.0).
    pub clean_session: bool,
    pub keep_alive: u16,
    pub client_id: String,
    pub will: Option<LastWill>,
    pub username: Option<String>,
    pub password: Option<Bytes>,
    /// MQTT 5.0 Connect Properties (empty for v3.1/v3.1.1).
    pub properties: MqttProperties,
}

/// MQTT `CONNACK` (2) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnAckPacket {
    pub session_present: bool,
    /// Return Code (v3.1/v3.1.1: `0..=5`) or Reason Code (v5.0).
    pub code: u8,
    /// MQTT 5.0 CONNACK Properties (encoded as `0x00` when empty).
    pub properties: MqttProperties,
}

/// MQTT `PUBLISH` (3) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishPacket {
    pub dup: bool,
    pub qos: QoS,
    pub retain: bool,
    pub topic: String,
    pub packet_id: Option<u16>,
    pub properties: MqttProperties,
    pub payload: Bytes,
}

/// Shared body for `PUBACK` (4), `PUBREC` (5), `PUBREL` (6), and `PUBCOMP` (7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubAckLike {
    pub packet_id: u16,
    /// MQTT 5.0 Reason Code (defaults to `0x00` Success; ignored in v3.1/v3.1.1).
    pub reason_code: u8,
    /// MQTT 5.0 Properties (ignored in v3.1/v3.1.1).
    pub properties: MqttProperties,
}

impl PubAckLike {
    pub fn success(packet_id: u16) -> Self {
        Self {
            packet_id,
            reason_code: reason_v5::SUCCESS,
            properties: MqttProperties::default(),
        }
    }

    pub fn with_reason(packet_id: u16, reason_code: u8) -> Self {
        Self {
            packet_id,
            reason_code,
            properties: MqttProperties::default(),
        }
    }
}

/// Single topic filter entry inside `SUBSCRIBE` (8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeFilter {
    pub topic_filter: String,
    pub qos: QoS,
    /// MQTT 5.0 No Local option (bit 2).
    pub no_local: bool,
    /// MQTT 5.0 Retain As Published option (bit 3).
    pub retain_as_published: bool,
    /// MQTT 5.0 Retain Handling option (bits 5..4: `0`, `1`, or `2`).
    pub retain_handling: u8,
}

impl SubscribeFilter {
    pub fn simple(topic_filter: impl Into<String>, qos: QoS) -> Self {
        Self {
            topic_filter: topic_filter.into(),
            qos,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }
    }
}

/// MQTT `SUBSCRIBE` (8) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribePacket {
    pub packet_id: u16,
    pub properties: MqttProperties,
    pub filters: Vec<SubscribeFilter>,
}

/// MQTT `SUBACK` (9) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubAckPacket {
    pub packet_id: u16,
    pub properties: MqttProperties,
    pub return_codes: Vec<u8>,
}

/// MQTT `UNSUBSCRIBE` (10) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubscribePacket {
    pub packet_id: u16,
    pub properties: MqttProperties,
    pub filters: Vec<String>,
}

/// MQTT `UNSUBACK` (11) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubAckPacket {
    pub packet_id: u16,
    pub properties: MqttProperties,
    /// MQTT 5.0 Reason Codes (empty in v3.1/v3.1.1).
    pub reason_codes: Vec<u8>,
}

/// MQTT `DISCONNECT` (14) packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisconnectPacket {
    /// MQTT 5.0 Reason Code (always `0x00` in v3.1/v3.1.1).
    pub reason_code: u8,
    pub properties: MqttProperties,
}

impl Default for DisconnectPacket {
    fn default() -> Self {
        Self {
            reason_code: reason_v5::NORMAL_DISCONNECTION,
            properties: MqttProperties::default(),
        }
    }
}

/// Full set of MQTT 3.1 / 3.1.1 / 5.0 control packets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttPacket {
    Connect(Box<ConnectPacket>),
    ConnAck(ConnAckPacket),
    Publish(PublishPacket),
    PubAck(PubAckLike),
    PubRec(PubAckLike),
    PubRel(PubAckLike),
    PubComp(PubAckLike),
    Subscribe(SubscribePacket),
    SubAck(SubAckPacket),
    Unsubscribe(UnsubscribePacket),
    UnsubAck(UnsubAckPacket),
    PingReq,
    PingResp,
    Disconnect(DisconnectPacket),
}

/// Error returned specifically when decoding an initial `CONNECT` packet so the server
/// can respond with `CONNACK` Unacceptable/Unsupported Protocol Version or Payload Format Invalid
/// before closing.
#[derive(Debug)]
pub enum ConnectDecodeError {
    UnsupportedProtocol { name: String, level: u8 },
    PayloadFormatInvalid { version: ProtocolVersion, message: String },
    Other(RustMqError),
}

impl From<RustMqError> for ConnectDecodeError {
    fn from(e: RustMqError) -> Self {
        Self::Other(e)
    }
}

// =============================================================================
// Primitive Wire Helpers (Variable Byte Integer, UTF-8 String, Binary Data)
// =============================================================================

/// Encode an MQTT Variable Byte Integer (1..=4 bytes).
pub fn encode_varint(mut value: u32, dst: &mut BytesMut) -> Result<()> {
    if value > MAX_VARINT {
        return Err(RustMqError::Protocol(format!(
            "MQTT variable byte integer out of range: {value}"
        )));
    }
    loop {
        let mut encoded_byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded_byte |= 0x80;
        }
        dst.put_u8(encoded_byte);
        if value == 0 {
            break;
        }
    }
    Ok(())
}

/// Decode an MQTT Variable Byte Integer (1..=4 bytes) from `cur`.
pub fn decode_varint(cur: &mut &[u8]) -> Result<u32> {
    let mut multiplier: u32 = 1;
    let mut value: u32 = 0;

    for i in 0..4 {
        if cur.is_empty() {
            return Err(RustMqError::Protocol(
                "truncated MQTT variable byte integer".into(),
            ));
        }
        let byte = cur[0];
        *cur = &cur[1..];
        // MQTT 3.1.1 §2.2.3 & MQTT 5.0 §1.5.5: variable byte integers MUST use minimum bytes.
        if i > 0 && byte == 0 {
            return Err(RustMqError::Protocol(
                "overlong MQTT variable byte integer".into(),
            ));
        }
        value += u32::from(byte & 0x7F) * multiplier;
        if (byte & 0x80) == 0 {
            return Ok(value);
        }
        if i == 3 {
            return Err(RustMqError::Protocol(
                "malformed MQTT variable byte integer (> 4 bytes)".into(),
            ));
        }
        multiplier *= 128;
    }

    unreachable!()
}

/// Peek a variable byte integer from the front of `buf` without consuming bytes.
/// Returns `Ok(None)` if more bytes are required, `Ok(Some((value, bytes_consumed)))` if complete.
fn peek_varint(buf: &[u8]) -> Result<Option<(u32, usize)>> {
    let mut multiplier: u32 = 1;
    let mut value: u32 = 0;

    for i in 0..4 {
        let Some(&byte) = buf.get(i) else {
            return Ok(None);
        };
        if i > 0 && byte == 0 {
            return Err(RustMqError::Protocol(
                "overlong MQTT variable byte integer".into(),
            ));
        }
        value += u32::from(byte & 0x7F) * multiplier;
        if (byte & 0x80) == 0 {
            return Ok(Some((value, i + 1)));
        }
        if i == 3 {
            return Err(RustMqError::Protocol(
                "malformed MQTT variable byte integer (> 4 bytes)".into(),
            ));
        }
        multiplier *= 128;
    }
    unreachable!()
}

fn read_u8(cur: &mut &[u8]) -> Result<u8> {
    if cur.is_empty() {
        return Err(RustMqError::Protocol("unexpected EOF reading u8".into()));
    }
    let v = cur[0];
    *cur = &cur[1..];
    Ok(v)
}

fn read_u16(cur: &mut &[u8]) -> Result<u16> {
    if cur.len() < 2 {
        return Err(RustMqError::Protocol("unexpected EOF reading u16".into()));
    }
    let v = u16::from_be_bytes([cur[0], cur[1]]);
    *cur = &cur[2..];
    Ok(v)
}

fn read_u32(cur: &mut &[u8]) -> Result<u32> {
    if cur.len() < 4 {
        return Err(RustMqError::Protocol("unexpected EOF reading u32".into()));
    }
    let v = u32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
    *cur = &cur[4..];
    Ok(v)
}

fn encode_utf8_string(s: &str, dst: &mut BytesMut) -> Result<()> {
    if s.contains('\0') {
        return Err(RustMqError::Protocol(
            "MQTT UTF-8 string must not contain NUL".into(),
        ));
    }
    let len = u16::try_from(s.len()).map_err(|_| {
        RustMqError::Protocol(format!("MQTT UTF-8 string exceeds 65535 bytes: {}", s.len()))
    })?;
    dst.put_u16(len);
    dst.extend_from_slice(s.as_bytes());
    Ok(())
}

fn decode_utf8_string(cur: &mut &[u8]) -> Result<String> {
    let len = usize::from(read_u16(cur)?);
    if cur.len() < len {
        return Err(RustMqError::Protocol(format!(
            "truncated MQTT UTF-8 string: need {len} bytes, have {}",
            cur.len()
        )));
    }
    let raw = &cur[..len];
    *cur = &cur[len..];
    let s = std::str::from_utf8(raw)
        .map_err(|e| RustMqError::Protocol(format!("invalid UTF-8 in MQTT string: {e}")))?;
    if s.contains('\0') {
        return Err(RustMqError::Protocol(
            "MQTT UTF-8 string contains forbidden NUL byte".into(),
        ));
    }
    Ok(s.to_owned())
}

fn encode_binary_data(data: &[u8], dst: &mut BytesMut) -> Result<()> {
    let len = u16::try_from(data.len()).map_err(|_| {
        RustMqError::Protocol(format!(
            "MQTT binary data exceeds 65535 bytes: {}",
            data.len()
        ))
    })?;
    dst.put_u16(len);
    dst.extend_from_slice(data);
    Ok(())
}

fn decode_binary_data(cur: &mut &[u8]) -> Result<Bytes> {
    let len = usize::from(read_u16(cur)?);
    if cur.len() < len {
        return Err(RustMqError::Protocol(format!(
            "truncated MQTT binary data: need {len} bytes, have {}",
            cur.len()
        )));
    }
    let bytes = Bytes::copy_from_slice(&cur[..len]);
    *cur = &cur[len..];
    Ok(bytes)
}

// =============================================================================
// Packet Encoding
// =============================================================================

/// Encode an `MqttPacket` into `dst` according to `version`.
pub fn encode_packet(
    packet: &MqttPacket,
    version: ProtocolVersion,
    dst: &mut BytesMut,
) -> Result<()> {
    let mut body = BytesMut::new();
    let header_byte: u8 = match packet {
        MqttPacket::Connect(c) => {
            encode_utf8_string(c.version.protocol_name(), &mut body)?;
            body.put_u8(c.version.protocol_level());

            let mut flags = 0u8;
            if c.clean_session {
                flags |= 0x02;
            }
            if let Some(ref will) = c.will {
                flags |= 0x04;
                flags |= (will.qos.as_u8() & 0x03) << 3;
                if will.retain {
                    flags |= 0x20;
                }
            }
            if c.password.is_some() {
                flags |= 0x40;
            }
            if c.username.is_some() {
                flags |= 0x80;
            }
            body.put_u8(flags);
            body.put_u16(c.keep_alive);

            if c.version.is_v5() {
                c.properties.encode(&mut body)?;
            }

            encode_utf8_string(&c.client_id, &mut body)?;
            if let Some(ref will) = c.will {
                if c.version.is_v5() {
                    will.properties.encode(&mut body)?;
                }
                encode_utf8_string(&will.topic, &mut body)?;
                encode_binary_data(&will.payload, &mut body)?;
            }
            if let Some(ref user) = c.username {
                encode_utf8_string(user, &mut body)?;
            }
            if let Some(ref pass) = c.password {
                encode_binary_data(pass, &mut body)?;
            }
            PACKET_CONNECT << 4
        }
        MqttPacket::ConnAck(ack) => {
            // MQTT 3.1 §3.2: connect acknowledge flags byte is reserved (must be 0x00).
            let ack_flags = if version == ProtocolVersion::V31 {
                0
            } else {
                u8::from(ack.session_present)
            };
            body.put_u8(ack_flags);
            body.put_u8(ack.code);
            if version.is_v5() {
                ack.properties.encode(&mut body)?;
            }
            PACKET_CONNACK << 4
        }
        MqttPacket::Publish(pub_pkt) => {
            encode_utf8_string(&pub_pkt.topic, &mut body)?;
            if pub_pkt.qos != QoS::AtMostOnce {
                let pid = pub_pkt.packet_id.ok_or_else(|| {
                    RustMqError::Protocol("PUBLISH with QoS > 0 requires packet_id".into())
                })?;
                if pid == 0 {
                    return Err(RustMqError::Protocol(
                        "PUBLISH packet_id must not be 0".into(),
                    ));
                }
                body.put_u16(pid);
            }
            if version.is_v5() {
                pub_pkt.properties.encode(&mut body)?;
            }
            body.extend_from_slice(&pub_pkt.payload);

            let mut flags = (pub_pkt.qos.as_u8() & 0x03) << 1;
            if pub_pkt.dup && pub_pkt.qos != QoS::AtMostOnce {
                flags |= 0x08;
            }
            if pub_pkt.retain {
                flags |= 0x01;
            }
            (PACKET_PUBLISH << 4) | flags
        }
        MqttPacket::PubAck(ack) => {
            encode_puback_like(ack, version, &mut body)?;
            PACKET_PUBACK << 4
        }
        MqttPacket::PubRec(ack) => {
            encode_puback_like(ack, version, &mut body)?;
            PACKET_PUBREC << 4
        }
        MqttPacket::PubRel(ack) => {
            encode_puback_like(ack, version, &mut body)?;
            // MQTT spec: PUBREL fixed header flags MUST be 0b0010 -> 0x62!
            (PACKET_PUBREL << 4) | 0x02
        }
        MqttPacket::PubComp(ack) => {
            encode_puback_like(ack, version, &mut body)?;
            PACKET_PUBCOMP << 4
        }
        MqttPacket::Subscribe(sub) => {
            if sub.packet_id == 0 {
                return Err(RustMqError::Protocol(
                    "SUBSCRIBE packet_id must not be 0".into(),
                ));
            }
            if sub.filters.is_empty() {
                return Err(RustMqError::Protocol(
                    "SUBSCRIBE must include at least one filter".into(),
                ));
            }
            body.put_u16(sub.packet_id);
            if version.is_v5() {
                sub.properties.encode(&mut body)?;
            }
            for f in &sub.filters {
                encode_utf8_string(&f.topic_filter, &mut body)?;
                let mut opts = f.qos.as_u8() & 0x03;
                if version.is_v5() {
                    if f.no_local {
                        opts |= 0x04;
                    }
                    if f.retain_as_published {
                        opts |= 0x08;
                    }
                    opts |= (f.retain_handling & 0x03) << 4;
                }
                body.put_u8(opts);
            }
            // MQTT spec: SUBSCRIBE fixed header flags MUST be 0b0010 -> 0x82!
            (PACKET_SUBSCRIBE << 4) | 0x02
        }
        MqttPacket::SubAck(suback) => {
            body.put_u16(suback.packet_id);
            if version.is_v5() {
                suback.properties.encode(&mut body)?;
            }
            body.extend_from_slice(&suback.return_codes);
            PACKET_SUBACK << 4
        }
        MqttPacket::Unsubscribe(unsub) => {
            if unsub.packet_id == 0 {
                return Err(RustMqError::Protocol(
                    "UNSUBSCRIBE packet_id must not be 0".into(),
                ));
            }
            if unsub.filters.is_empty() {
                return Err(RustMqError::Protocol(
                    "UNSUBSCRIBE must include at least one filter".into(),
                ));
            }
            body.put_u16(unsub.packet_id);
            if version.is_v5() {
                unsub.properties.encode(&mut body)?;
            }
            for filter in &unsub.filters {
                encode_utf8_string(filter, &mut body)?;
            }
            // MQTT spec: UNSUBSCRIBE fixed header flags MUST be 0b0010 -> 0xA2!
            (PACKET_UNSUBSCRIBE << 4) | 0x02
        }
        MqttPacket::UnsubAck(unsuback) => {
            body.put_u16(unsuback.packet_id);
            if version.is_v5() {
                unsuback.properties.encode(&mut body)?;
                body.extend_from_slice(&unsuback.reason_codes);
            }
            PACKET_UNSUBACK << 4
        }
        MqttPacket::PingReq => PACKET_PINGREQ << 4,
        MqttPacket::PingResp => PACKET_PINGRESP << 4,
        MqttPacket::Disconnect(disc) => {
            if version.is_v5() {
                if !disc.properties.is_empty() {
                    body.put_u8(disc.reason_code);
                    disc.properties.encode(&mut body)?;
                } else if disc.reason_code != reason_v5::NORMAL_DISCONNECTION {
                    body.put_u8(disc.reason_code);
                }
            }
            PACKET_DISCONNECT << 4
        }
    };

    let rem_len = u32::try_from(body.len())
        .map_err(|_| RustMqError::Protocol("MQTT packet exceeds maximum length".into()))?;
    dst.put_u8(header_byte);
    encode_varint(rem_len, dst)?;
    dst.extend_from_slice(&body);
    Ok(())
}

fn encode_puback_like(
    ack: &PubAckLike,
    version: ProtocolVersion,
    body: &mut BytesMut,
) -> Result<()> {
    if ack.packet_id == 0 {
        return Err(RustMqError::Protocol(
            "PUBACK/PUBREC/PUBREL/PUBCOMP packet_id must not be 0".into(),
        ));
    }
    body.put_u16(ack.packet_id);
    if version.is_v5() {
        if !ack.properties.is_empty() {
            body.put_u8(ack.reason_code);
            ack.properties.encode(body)?;
        } else if ack.reason_code != reason_v5::SUCCESS {
            body.put_u8(ack.reason_code);
        }
    }
    Ok(())
}

/// Convenience helper: encode a single packet into a fresh `BytesMut`.
pub fn encode_packet_to_bytes(packet: &MqttPacket, version: ProtocolVersion) -> Result<BytesMut> {
    let mut buf = BytesMut::new();
    encode_packet(packet, version, &mut buf)?;
    Ok(buf)
}

// =============================================================================
// Packet Decoding (Framing + Cancel-Safe Stream Support)
// =============================================================================

/// Attempt to extract one complete MQTT frame `(fixed_header_byte, payload_bytes)` from `buf`.
/// Returns `Ok(None)` when `buf` does not yet hold the entire frame.
fn try_take_frame(buf: &mut BytesMut) -> Result<Option<(u8, Bytes)>> {
    if buf.len() < 2 {
        return Ok(None);
    }
    let header_byte = buf[0];
    let Some((rem_len_u32, varint_len)) = peek_varint(&buf[1..])? else {
        return Ok(None);
    };
    let rem_len = rem_len_u32 as usize;
    if rem_len > MAX_PACKET_REMAINING_LEN {
        return Err(RustMqError::Protocol(format!(
            "MQTT packet remaining length {rem_len} exceeds maximum {MAX_PACKET_REMAINING_LEN}"
        )));
    }
    let total_len = 1 + varint_len + rem_len;
    if buf.len() < total_len {
        return Ok(None);
    }
    buf.advance(1 + varint_len);
    let body = buf.split_to(rem_len).freeze();
    Ok(Some((header_byte, body)))
}

/// Cancel-safe frame decoder for the initial `CONNECT` packet.
pub fn try_decode_connect(
    buf: &mut BytesMut,
) -> std::result::Result<Option<ConnectPacket>, ConnectDecodeError> {
    let Some((header_byte, body)) = try_take_frame(buf)? else {
        return Ok(None);
    };
    let packet_type = header_byte >> 4;
    let flags = header_byte & 0x0F;
    if packet_type != PACKET_CONNECT {
        return Err(ConnectDecodeError::Other(RustMqError::Protocol(format!(
            "first packet on MQTT connection must be CONNECT (1), got {packet_type}"
        ))));
    }
    if flags != 0 {
        return Err(ConnectDecodeError::Other(RustMqError::Protocol(format!(
            "invalid CONNECT fixed header flags: 0x{flags:X}"
        ))));
    }
    decode_connect_body(&body).map(Some)
}

/// Cancel-safe frame decoder for any MQTT packet once protocol `version` is negotiated.
pub fn try_decode_packet(
    buf: &mut BytesMut,
    version: ProtocolVersion,
) -> Result<Option<MqttPacket>> {
    let Some((header_byte, body)) = try_take_frame(buf)? else {
        return Ok(None);
    };
    decode_frame(header_byte, body, version).map(Some)
}

/// Decode a complete MQTT packet from a byte slice (used in unit tests and stream helpers).
pub fn decode_packet(raw: &[u8], version: ProtocolVersion) -> Result<MqttPacket> {
    let mut buf = BytesMut::from(raw);
    let pkt = try_decode_packet(&mut buf, version)?
        .ok_or_else(|| RustMqError::Protocol("incomplete MQTT packet".into()))?;
    if !buf.is_empty() {
        return Err(RustMqError::Protocol(format!(
            "unexpected {} trailing bytes after MQTT packet",
            buf.len()
        )));
    }
    Ok(pkt)
}

fn decode_frame(header_byte: u8, body: Bytes, version: ProtocolVersion) -> Result<MqttPacket> {
    let packet_type = header_byte >> 4;
    let flags = header_byte & 0x0F;

    match packet_type {
        PACKET_CONNECT => {
            if flags != 0 {
                return Err(RustMqError::Protocol(format!(
                    "invalid CONNECT flags: 0x{flags:X}"
                )));
            }
            let connect = decode_connect_body(&body).map_err(|e| match e {
                ConnectDecodeError::UnsupportedProtocol { name, level } => RustMqError::Protocol(
                    format!("unsupported MQTT protocol name={name:?} level={level}"),
                ),
                ConnectDecodeError::PayloadFormatInvalid { message, .. } => {
                    RustMqError::Protocol(message)
                }
                ConnectDecodeError::Other(err) => err,
            })?;
            Ok(MqttPacket::Connect(Box::new(connect)))
        }
        PACKET_CONNACK => {
            require_flags("CONNACK", flags, 0x00)?;
            let mut cur = body.as_ref();
            let ack_flags = read_u8(&mut cur)?;
            if (ack_flags & !0x01) != 0 {
                return Err(RustMqError::Protocol(format!(
                    "invalid CONNACK acknowledge flags: 0x{ack_flags:02X}"
                )));
            }
            let code = read_u8(&mut cur)?;
            let properties = if version.is_v5() {
                MqttProperties::decode_for(&mut cur, PropertyContext::ConnAck)?
            } else {
                MqttProperties::default()
            };
            ensure_consumed("CONNACK", cur)?;
            Ok(MqttPacket::ConnAck(ConnAckPacket {
                session_present: (ack_flags & 0x01) != 0,
                code,
                properties,
            }))
        }
        PACKET_PUBLISH => {
            let dup = (flags & 0x08) != 0;
            let qos = QoS::from_u8((flags >> 1) & 0x03)?;
            let retain = (flags & 0x01) != 0;
            if qos == QoS::AtMostOnce && dup {
                return Err(RustMqError::Protocol(
                    "PUBLISH with QoS 0 must have DUP flag cleared".into(),
                ));
            }
            let mut cur = body.as_ref();
            let topic = decode_utf8_string(&mut cur)?;
            let packet_id = if qos != QoS::AtMostOnce {
                let pid = read_u16(&mut cur)?;
                if pid == 0 {
                    return Err(RustMqError::Protocol(
                        "PUBLISH with QoS > 0 must have non-zero packet_id".into(),
                    ));
                }
                Some(pid)
            } else {
                None
            };
            let properties = if version.is_v5() {
                MqttProperties::decode_for(&mut cur, PropertyContext::Publish)?
            } else {
                MqttProperties::default()
            };
            let payload_offset = body.len() - cur.len();
            let payload = body.slice(payload_offset..);
            if version.is_v5()
                && properties.payload_format_indicator == Some(1)
                && std::str::from_utf8(&payload).is_err()
            {
                return Err(RustMqError::Protocol(
                    "MQTT 5.0 PUBLISH Payload Format Indicator=1 requires valid UTF-8 payload"
                        .into(),
                ));
            }
            Ok(MqttPacket::Publish(PublishPacket {
                dup,
                qos,
                retain,
                topic,
                packet_id,
                properties,
                payload,
            }))
        }
        PACKET_PUBACK => {
            require_flags("PUBACK", flags, 0x00)?;
            Ok(MqttPacket::PubAck(decode_puback_like(
                "PUBACK", &body, version,
            )?))
        }
        PACKET_PUBREC => {
            require_flags("PUBREC", flags, 0x00)?;
            Ok(MqttPacket::PubRec(decode_puback_like(
                "PUBREC", &body, version,
            )?))
        }
        PACKET_PUBREL => {
            // MQTT spec §3.6.1: PUBREL fixed header MUST be 0x62!
            require_flags("PUBREL", flags, 0x02)?;
            Ok(MqttPacket::PubRel(decode_puback_like(
                "PUBREL", &body, version,
            )?))
        }
        PACKET_PUBCOMP => {
            require_flags("PUBCOMP", flags, 0x00)?;
            Ok(MqttPacket::PubComp(decode_puback_like(
                "PUBCOMP", &body, version,
            )?))
        }
        PACKET_SUBSCRIBE => {
            // MQTT spec §3.8.1: SUBSCRIBE fixed header MUST be 0x82!
            require_flags("SUBSCRIBE", flags, 0x02)?;
            let mut cur = body.as_ref();
            let packet_id = read_u16(&mut cur)?;
            if packet_id == 0 {
                return Err(RustMqError::Protocol(
                    "SUBSCRIBE packet_id must not be 0".into(),
                ));
            }
            let properties = if version.is_v5() {
                MqttProperties::decode_for(&mut cur, PropertyContext::Subscribe)?
            } else {
                MqttProperties::default()
            };
            let mut filters = Vec::new();
            while !cur.is_empty() {
                if filters.len() >= MAX_SUBSCRIPTION_FILTERS {
                    return Err(RustMqError::Protocol(format!(
                        "SUBSCRIBE exceeds maximum of {MAX_SUBSCRIPTION_FILTERS} topic filters"
                    )));
                }
                let topic_filter = decode_utf8_string(&mut cur)?;
                let opts = read_u8(&mut cur)?;
                let qos = QoS::from_u8(opts & 0x03)?;
                let (no_local, retain_as_published, retain_handling) = if version.is_v5() {
                    if (opts & 0xC0) != 0 {
                        return Err(RustMqError::Protocol(format!(
                            "SUBSCRIBE options reserved bits set: 0x{opts:02X}"
                        )));
                    }
                    let rh = (opts >> 4) & 0x03;
                    if rh > 2 {
                        return Err(RustMqError::Protocol(format!(
                            "invalid MQTT 5.0 retain handling option: {rh}"
                        )));
                    }
                    ((opts & 0x04) != 0, (opts & 0x08) != 0, rh)
                } else {
                    if (opts & !0x03) != 0 {
                        return Err(RustMqError::Protocol(format!(
                            "SUBSCRIBE QoS byte reserved bits set in MQTT 3.1.1: 0x{opts:02X}"
                        )));
                    }
                    (false, false, 0)
                };
                filters.push(SubscribeFilter {
                    topic_filter,
                    qos,
                    no_local,
                    retain_as_published,
                    retain_handling,
                });
            }
            if filters.is_empty() {
                return Err(RustMqError::Protocol(
                    "SUBSCRIBE packet must contain at least one topic filter".into(),
                ));
            }
            Ok(MqttPacket::Subscribe(SubscribePacket {
                packet_id,
                properties,
                filters,
            }))
        }
        PACKET_SUBACK => {
            require_flags("SUBACK", flags, 0x00)?;
            let mut cur = body.as_ref();
            let packet_id = read_u16(&mut cur)?;
            let properties = if version.is_v5() {
                MqttProperties::decode_for(&mut cur, PropertyContext::SubAck)?
            } else {
                MqttProperties::default()
            };
            if cur.is_empty() {
                return Err(RustMqError::Protocol(
                    "SUBACK must contain at least one return code".into(),
                ));
            }
            Ok(MqttPacket::SubAck(SubAckPacket {
                packet_id,
                properties,
                return_codes: cur.to_vec(),
            }))
        }
        PACKET_UNSUBSCRIBE => {
            // MQTT spec §3.10.1: UNSUBSCRIBE fixed header MUST be 0xA2!
            require_flags("UNSUBSCRIBE", flags, 0x02)?;
            let mut cur = body.as_ref();
            let packet_id = read_u16(&mut cur)?;
            if packet_id == 0 {
                return Err(RustMqError::Protocol(
                    "UNSUBSCRIBE packet_id must not be 0".into(),
                ));
            }
            let properties = if version.is_v5() {
                MqttProperties::decode_for(&mut cur, PropertyContext::Unsubscribe)?
            } else {
                MqttProperties::default()
            };
            let mut filters = Vec::new();
            while !cur.is_empty() {
                if filters.len() >= MAX_SUBSCRIPTION_FILTERS {
                    return Err(RustMqError::Protocol(format!(
                        "UNSUBSCRIBE exceeds maximum of {MAX_SUBSCRIPTION_FILTERS} topic filters"
                    )));
                }
                filters.push(decode_utf8_string(&mut cur)?);
            }
            if filters.is_empty() {
                return Err(RustMqError::Protocol(
                    "UNSUBSCRIBE packet must contain at least one topic filter".into(),
                ));
            }
            Ok(MqttPacket::Unsubscribe(UnsubscribePacket {
                packet_id,
                properties,
                filters,
            }))
        }
        PACKET_UNSUBACK => {
            require_flags("UNSUBACK", flags, 0x00)?;
            let mut cur = body.as_ref();
            let packet_id = read_u16(&mut cur)?;
            let (properties, reason_codes) = if version.is_v5() {
                let props = MqttProperties::decode_for(&mut cur, PropertyContext::UnsubAck)?;
                (props, cur.to_vec())
            } else {
                ensure_consumed("UNSUBACK", cur)?;
                (MqttProperties::default(), Vec::new())
            };
            Ok(MqttPacket::UnsubAck(UnsubAckPacket {
                packet_id,
                properties,
                reason_codes,
            }))
        }
        PACKET_PINGREQ => {
            require_flags("PINGREQ", flags, 0x00)?;
            ensure_consumed("PINGREQ", &body)?;
            Ok(MqttPacket::PingReq)
        }
        PACKET_PINGRESP => {
            require_flags("PINGRESP", flags, 0x00)?;
            ensure_consumed("PINGRESP", &body)?;
            Ok(MqttPacket::PingResp)
        }
        PACKET_DISCONNECT => {
            require_flags("DISCONNECT", flags, 0x00)?;
            let mut cur = body.as_ref();
            if !version.is_v5() {
                ensure_consumed("DISCONNECT", cur)?;
                return Ok(MqttPacket::Disconnect(DisconnectPacket::default()));
            }
            if cur.is_empty() {
                return Ok(MqttPacket::Disconnect(DisconnectPacket::default()));
            }
            let reason_code = read_u8(&mut cur)?;
            let properties = if cur.is_empty() {
                MqttProperties::default()
            } else {
                MqttProperties::decode_for(&mut cur, PropertyContext::Disconnect)?
            };
            ensure_consumed("DISCONNECT", cur)?;
            Ok(MqttPacket::Disconnect(DisconnectPacket {
                reason_code,
                properties,
            }))
        }
        other => Err(RustMqError::Protocol(format!(
            "unsupported MQTT control packet type: {other}"
        ))),
    }
}

fn decode_connect_body(body: &[u8]) -> std::result::Result<ConnectPacket, ConnectDecodeError> {
    let mut cur = body;
    let proto_name = decode_utf8_string(&mut cur)?;
    let proto_level = read_u8(&mut cur)?;

    let version = match (proto_name.as_str(), proto_level) {
        ("MQIsdp", 3) => ProtocolVersion::V31,
        ("MQTT", 4) => ProtocolVersion::V311,
        ("MQTT", 5) => ProtocolVersion::V5,
        _ => {
            return Err(ConnectDecodeError::UnsupportedProtocol {
                name: proto_name,
                level: proto_level,
            });
        }
    };

    let connect_flags = read_u8(&mut cur)?;
    if (connect_flags & 0x01) != 0 {
        return Err(RustMqError::Protocol(
            "CONNECT reserved flag bit 0 must be 0".into(),
        )
        .into());
    }

    let clean_session = (connect_flags & 0x02) != 0;
    let will_flag = (connect_flags & 0x04) != 0;
    let will_qos_raw = (connect_flags >> 3) & 0x03;
    let will_retain = (connect_flags & 0x20) != 0;
    let password_flag = (connect_flags & 0x40) != 0;
    let username_flag = (connect_flags & 0x80) != 0;

    if !will_flag && (will_qos_raw != 0 || will_retain) {
        return Err(RustMqError::Protocol(
            "CONNECT will QoS and will retain must be 0 when will flag is 0".into(),
        )
        .into());
    }
    let will_qos = if will_flag {
        QoS::from_u8(will_qos_raw)?
    } else {
        QoS::AtMostOnce
    };

    if !version.is_v5() && !username_flag && password_flag {
        return Err(RustMqError::Protocol(
            "CONNECT password flag cannot be set without username flag in MQTT 3.1/3.1.1".into(),
        )
        .into());
    }

    let keep_alive = read_u16(&mut cur)?;
    let properties = if version.is_v5() {
        MqttProperties::decode_for(&mut cur, PropertyContext::Connect)?
    } else {
        MqttProperties::default()
    };

    let client_id = decode_utf8_string(&mut cur)?;

    let will = if will_flag {
        let will_properties = if version.is_v5() {
            MqttProperties::decode_for(&mut cur, PropertyContext::Will)?
        } else {
            MqttProperties::default()
        };
        let topic = decode_utf8_string(&mut cur)?;
        let payload = decode_binary_data(&mut cur)?;
        if version.is_v5()
            && will_properties.payload_format_indicator == Some(1)
            && std::str::from_utf8(&payload).is_err()
        {
            return Err(ConnectDecodeError::PayloadFormatInvalid {
                version,
                message: "MQTT 5.0 Will Payload Format Indicator=1 requires valid UTF-8 payload"
                    .into(),
            });
        }
        Some(LastWill {
            topic,
            payload,
            qos: will_qos,
            retain: will_retain,
            properties: will_properties,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(decode_utf8_string(&mut cur)?)
    } else {
        None
    };

    let password = if password_flag {
        Some(decode_binary_data(&mut cur)?)
    } else {
        None
    };

    ensure_consumed("CONNECT", cur)?;

    Ok(ConnectPacket {
        version,
        clean_session,
        keep_alive,
        client_id,
        will,
        username,
        password,
        properties,
    })
}

fn decode_puback_like(
    name: &'static str,
    body: &[u8],
    version: ProtocolVersion,
) -> Result<PubAckLike> {
    let mut cur = body;
    let packet_id = read_u16(&mut cur)?;
    if packet_id == 0 {
        return Err(RustMqError::Protocol(format!(
            "{name} packet_id must not be 0"
        )));
    }
    if !version.is_v5() {
        ensure_consumed(name, cur)?;
        return Ok(PubAckLike::success(packet_id));
    }
    if cur.is_empty() {
        return Ok(PubAckLike::success(packet_id));
    }
    let reason_code = read_u8(&mut cur)?;
    let properties = if cur.is_empty() {
        MqttProperties::default()
    } else {
        MqttProperties::decode_for(&mut cur, PropertyContext::PubAckLike)?
    };
    ensure_consumed(name, cur)?;
    Ok(PubAckLike {
        packet_id,
        reason_code,
        properties,
    })
}

fn require_flags(name: &'static str, actual: u8, expected: u8) -> Result<()> {
    if actual != expected {
        return Err(RustMqError::Protocol(format!(
            "invalid {name} fixed header flags: expected 0x{expected:X}, got 0x{actual:X}"
        )));
    }
    Ok(())
}

fn ensure_consumed(name: &'static str, remaining: &[u8]) -> Result<()> {
    if !remaining.is_empty() {
        return Err(RustMqError::Protocol(format!(
            "unexpected {} trailing bytes in {name} packet",
            remaining.len()
        )));
    }
    Ok(())
}

// =============================================================================
// Async Stream Helpers (used by tests and standalone clients)
// =============================================================================

/// Read one MQTT packet from an async stream using `buf` as persistent read buffer.
/// Returns `Ok(None)` on clean EOF before the start of a packet.
pub async fn read_packet_buffered<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    version: ProtocolVersion,
) -> Result<Option<MqttPacket>> {
    loop {
        if let Some(pkt) = try_decode_packet(buf, version)? {
            return Ok(Some(pkt));
        }
        let n = reader.read_buf(buf).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(RustMqError::Protocol(
                "unexpected EOF mid-MQTT packet".into(),
            ));
        }
    }
}

/// Encode and flush one MQTT packet directly to an async writer.
pub async fn write_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    packet: &MqttPacket,
    version: ProtocolVersion,
) -> Result<()> {
    let bytes = encode_packet_to_bytes(packet, version)?;
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_spec_boundaries() {
        let cases: &[(u32, &[u8])] = &[
            (0, &[0x00]),
            (127, &[0x7F]),
            (128, &[0x80, 0x01]),
            (16_383, &[0xFF, 0x7F]),
            (16_384, &[0x80, 0x80, 0x01]),
            (2_097_151, &[0xFF, 0xFF, 0x7F]),
            (2_097_152, &[0x80, 0x80, 0x80, 0x01]),
            (268_435_455, &[0xFF, 0xFF, 0xFF, 0x7F]),
        ];

        for &(val, expected) in cases {
            let mut buf = BytesMut::new();
            encode_varint(val, &mut buf).unwrap();
            assert_eq!(&buf[..], expected, "encode mismatch for {val}");

            let mut cur = &buf[..];
            let decoded = decode_varint(&mut cur).unwrap();
            assert_eq!(decoded, val);
            assert!(cur.is_empty());
        }

        let mut overflow = BytesMut::new();
        assert!(encode_varint(MAX_VARINT + 1, &mut overflow).is_err());

        let mut bad = &[0x80, 0x80, 0x80, 0x80][..];
        assert!(decode_varint(&mut bad).is_err());
    }

    #[test]
    fn roundtrip_all_v311_packets_and_exact_fixed_headers() {
        let v = ProtocolVersion::V311;

        let connect = MqttPacket::Connect(Box::new(ConnectPacket {
            version: v,
            clean_session: true,
            keep_alive: 60,
            client_id: "device-01".into(),
            will: Some(LastWill {
                topic: "devices/device-01/status".into(),
                payload: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
                properties: MqttProperties::default(),
            }),
            username: Some("guest".into()),
            password: Some(Bytes::from_static(b"guest")),
            properties: MqttProperties::default(),
        }));
        let raw = encode_packet_to_bytes(&connect, v).unwrap();
        assert_eq!(raw[0], 0x10);
        assert_eq!(decode_packet(&raw, v).unwrap(), connect);

        let connack = MqttPacket::ConnAck(ConnAckPacket {
            session_present: false,
            code: connack_v3::ACCEPTED,
            properties: MqttProperties::default(),
        });
        let raw = encode_packet_to_bytes(&connack, v).unwrap();
        assert_eq!(&raw[..], &[0x20, 0x02, 0x00, 0x00]);
        assert_eq!(decode_packet(&raw, v).unwrap(), connack);

        let publish = MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: "sensors/room1/temp".into(),
            packet_id: Some(42),
            properties: MqttProperties::default(),
            payload: Bytes::from_static(b"22.5"),
        });
        let raw = encode_packet_to_bytes(&publish, v).unwrap();
        assert_eq!(raw[0], 0x35); // type=3, dup=0, qos=2 (0100), retain=1 => 0x35
        assert_eq!(decode_packet(&raw, v).unwrap(), publish);

        let puback = MqttPacket::PubAck(PubAckLike::success(7));
        let raw = encode_packet_to_bytes(&puback, v).unwrap();
        assert_eq!(&raw[..], &[0x40, 0x02, 0x00, 0x07]);
        assert_eq!(decode_packet(&raw, v).unwrap(), puback);

        let pubrec = MqttPacket::PubRec(PubAckLike::success(8));
        let raw = encode_packet_to_bytes(&pubrec, v).unwrap();
        assert_eq!(&raw[..], &[0x50, 0x02, 0x00, 0x08]);
        assert_eq!(decode_packet(&raw, v).unwrap(), pubrec);

        let pubrel = MqttPacket::PubRel(PubAckLike::success(8));
        let raw = encode_packet_to_bytes(&pubrel, v).unwrap();
        assert_eq!(&raw[..], &[0x62, 0x02, 0x00, 0x08]); // exact 0x62!
        assert_eq!(decode_packet(&raw, v).unwrap(), pubrel);

        // Wrong PUBREL flags (0x60 instead of 0x62) must fail!
        assert!(decode_packet(&[0x60, 0x02, 0x00, 0x08], v).is_err());

        let pubcomp = MqttPacket::PubComp(PubAckLike::success(8));
        let raw = encode_packet_to_bytes(&pubcomp, v).unwrap();
        assert_eq!(&raw[..], &[0x70, 0x02, 0x00, 0x08]);
        assert_eq!(decode_packet(&raw, v).unwrap(), pubcomp);

        let sub = MqttPacket::Subscribe(SubscribePacket {
            packet_id: 10,
            properties: MqttProperties::default(),
            filters: vec![
                SubscribeFilter::simple("sensors/+/temp", QoS::AtLeastOnce),
                SubscribeFilter::simple("alerts/#", QoS::ExactlyOnce),
            ],
        });
        let raw = encode_packet_to_bytes(&sub, v).unwrap();
        assert_eq!(raw[0], 0x82); // exact 0x82!
        assert_eq!(decode_packet(&raw, v).unwrap(), sub);

        let suback = MqttPacket::SubAck(SubAckPacket {
            packet_id: 10,
            properties: MqttProperties::default(),
            return_codes: vec![0x01, 0x02],
        });
        let raw = encode_packet_to_bytes(&suback, v).unwrap();
        assert_eq!(&raw[..], &[0x90, 0x04, 0x00, 0x0A, 0x01, 0x02]);
        assert_eq!(decode_packet(&raw, v).unwrap(), suback);

        let unsub = MqttPacket::Unsubscribe(UnsubscribePacket {
            packet_id: 11,
            properties: MqttProperties::default(),
            filters: vec!["alerts/#".into()],
        });
        let raw = encode_packet_to_bytes(&unsub, v).unwrap();
        assert_eq!(raw[0], 0xA2); // exact 0xA2!
        assert_eq!(decode_packet(&raw, v).unwrap(), unsub);

        let unsuback = MqttPacket::UnsubAck(UnsubAckPacket {
            packet_id: 11,
            properties: MqttProperties::default(),
            reason_codes: Vec::new(),
        });
        let raw = encode_packet_to_bytes(&unsuback, v).unwrap();
        assert_eq!(&raw[..], &[0xB0, 0x02, 0x00, 0x0B]);
        assert_eq!(decode_packet(&raw, v).unwrap(), unsuback);

        let pingreq = encode_packet_to_bytes(&MqttPacket::PingReq, v).unwrap();
        assert_eq!(&pingreq[..], &[0xC0, 0x00]);
        assert_eq!(decode_packet(&pingreq, v).unwrap(), MqttPacket::PingReq);

        let pingresp = encode_packet_to_bytes(&MqttPacket::PingResp, v).unwrap();
        assert_eq!(&pingresp[..], &[0xD0, 0x00]);
        assert_eq!(decode_packet(&pingresp, v).unwrap(), MqttPacket::PingResp);

        let disc = MqttPacket::Disconnect(DisconnectPacket::default());
        let raw = encode_packet_to_bytes(&disc, v).unwrap();
        assert_eq!(&raw[..], &[0xE0, 0x00]);
        assert_eq!(decode_packet(&raw, v).unwrap(), disc);
    }

    #[test]
    fn roundtrip_v5_and_legacy_v31_packets() {
        // Legacy MQTT 3.1 ("MQIsdp", level 3)
        let v31_conn = MqttPacket::Connect(Box::new(ConnectPacket {
            version: ProtocolVersion::V31,
            clean_session: true,
            keep_alive: 30,
            client_id: "legacy-client".into(),
            will: None,
            username: None,
            password: None,
            properties: MqttProperties::default(),
        }));
        let raw = encode_packet_to_bytes(&v31_conn, ProtocolVersion::V31).unwrap();
        assert_eq!(
            decode_packet(&raw, ProtocolVersion::V31).unwrap(),
            v31_conn
        );

        // MQTT 5.0 CONNECT with Connect Properties & Will Properties
        let v5 = ProtocolVersion::V5;
        let mut conn_props = MqttProperties {
            session_expiry_interval: Some(3600),
            receive_maximum: Some(128),
            maximum_packet_size: Some(1_048_576),
            ..Default::default()
        };
        conn_props
            .user_properties
            .push(("env".into(), "prod".into()));

        let will_props = MqttProperties {
            will_delay_interval: Some(10),
            content_type: Some("text/plain".into()),
            ..Default::default()
        };

        let v5_conn = MqttPacket::Connect(Box::new(ConnectPacket {
            version: v5,
            clean_session: false,
            keep_alive: 45,
            client_id: "mqtt5-client".into(),
            will: Some(LastWill {
                topic: "status/mqtt5-client".into(),
                payload: Bytes::from_static(b"gone"),
                qos: QoS::AtLeastOnce,
                retain: false,
                properties: will_props,
            }),
            username: Some("guest".into()),
            password: Some(Bytes::from_static(b"guest")),
            properties: conn_props,
        }));
        let raw = encode_packet_to_bytes(&v5_conn, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_conn);

        // MQTT 5.0 CONNACK includes properties length byte 0x00 when empty!
        let v5_connack = MqttPacket::ConnAck(ConnAckPacket {
            session_present: true,
            code: reason_v5::SUCCESS,
            properties: MqttProperties::default(),
        });
        let raw = encode_packet_to_bytes(&v5_connack, v5).unwrap();
        assert_eq!(&raw[..], &[0x20, 0x03, 0x01, 0x00, 0x00]);
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_connack);

        // MQTT 5.0 PUBACK with optional reason + properties vs compact 2-byte form
        let compact_puback = decode_packet(&[0x40, 0x02, 0x00, 0x05], v5).unwrap();
        assert_eq!(compact_puback, MqttPacket::PubAck(PubAckLike::success(5)));

        let reason_only_puback = decode_packet(&[0x40, 0x03, 0x00, 0x05, 0x10], v5).unwrap();
        assert_eq!(
            reason_only_puback,
            MqttPacket::PubAck(PubAckLike::with_reason(5, reason_v5::NO_MATCHING_SUBSCRIBERS))
        );

        let full_puback = MqttPacket::PubAck(PubAckLike {
            packet_id: 5,
            reason_code: reason_v5::SUCCESS,
            properties: MqttProperties {
                reason_string: Some("ok".into()),
                ..Default::default()
            },
        });
        let raw = encode_packet_to_bytes(&full_puback, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), full_puback);

        // MQTT 5.0 PUBLISH with properties
        let mut pub_props = MqttProperties {
            payload_format_indicator: Some(1),
            message_expiry_interval: Some(60),
            content_type: Some("application/json".into()),
            response_topic: Some("reply/1".into()),
            correlation_data: Some(Bytes::from_static(b"corr-99")),
            ..Default::default()
        };
        pub_props.subscription_identifiers.push(7);
        pub_props
            .user_properties
            .push(("trace".into(), "abc".into()));
        let v5_pub = MqttPacket::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "orders/created".into(),
            packet_id: Some(99),
            properties: pub_props,
            payload: Bytes::from_static(br#"{"id":1}"#),
        });
        let raw = encode_packet_to_bytes(&v5_pub, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_pub);

        // MQTT 5.0 SUBSCRIBE + SUBACK + UNSUBSCRIBE + UNSUBACK + DISCONNECT
        let v5_sub = MqttPacket::Subscribe(SubscribePacket {
            packet_id: 12,
            properties: MqttProperties {
                subscription_identifiers: vec![3],
                ..Default::default()
            },
            filters: vec![SubscribeFilter {
                topic_filter: "events/#".into(),
                qos: QoS::ExactlyOnce,
                no_local: true,
                retain_as_published: true,
                retain_handling: 1,
            }],
        });
        let raw = encode_packet_to_bytes(&v5_sub, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_sub);

        let v5_unsuback = MqttPacket::UnsubAck(UnsubAckPacket {
            packet_id: 13,
            properties: MqttProperties::default(),
            reason_codes: vec![reason_v5::SUCCESS, reason_v5::NO_SUBSCRIPTION_EXISTED],
        });
        let raw = encode_packet_to_bytes(&v5_unsuback, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_unsuback);

        let v5_disc = MqttPacket::Disconnect(DisconnectPacket {
            reason_code: reason_v5::DISCONNECT_WITH_WILL_MESSAGE,
            properties: MqttProperties {
                session_expiry_interval: Some(0),
                ..Default::default()
            },
        });
        let raw = encode_packet_to_bytes(&v5_disc, v5).unwrap();
        assert_eq!(decode_packet(&raw, v5).unwrap(), v5_disc);
    }

    #[test]
    fn v5_properties_reject_duplicate_single_value_and_invalid_boolean_range() {
        let dup_buf: &[u8] = &[
            10,
            0x11, 0, 0, 0, 10,
            0x11, 0, 0, 0, 20,
        ];
        let mut cur = dup_buf;
        assert!(
            MqttProperties::decode(&mut cur).is_err(),
            "duplicate single-value MQTT 5.0 property must fail decode"
        );

        let bad_bool: &[u8] = &[2, 0x01, 2];
        let mut cur2 = bad_bool;
        assert!(
            MqttProperties::decode(&mut cur2).is_err(),
            "Payload Format Indicator > 1 must fail decode"
        );
    }
}

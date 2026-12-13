use bytes::{Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_core_rmq::{AmqpError, BasicProperties, DeliveredMessage, FieldTable, FieldValue, reply_code};
use uuid::Uuid;

use crate::codec::{Value, decode_all_values, decode_value, encode_value};

/// Standard ISO/IEC 19464 descriptor numeric codes.
pub mod descriptor {
    // Transport performatives
    pub const OPEN: u64 = 0x10;
    pub const BEGIN: u64 = 0x11;
    pub const ATTACH: u64 = 0x12;
    pub const FLOW: u64 = 0x13;
    pub const TRANSFER: u64 = 0x14;
    pub const DISPOSITION: u64 = 0x15;
    pub const DETACH: u64 = 0x16;
    pub const END: u64 = 0x17;
    pub const CLOSE: u64 = 0x18;

    // Transport error
    pub const ERROR: u64 = 0x1d;

    // Delivery states & outcomes
    pub const RECEIVED: u64 = 0x23;
    pub const ACCEPTED: u64 = 0x24;
    pub const REJECTED: u64 = 0x25;
    pub const RELEASED: u64 = 0x26;
    pub const MODIFIED: u64 = 0x27;

    // Termini
    pub const SOURCE: u64 = 0x28;
    pub const TARGET: u64 = 0x29;
    pub const COORDINATOR: u64 = 0x30;

    // SASL performatives
    pub const SASL_MECHANISMS: u64 = 0x40;
    pub const SASL_INIT: u64 = 0x41;
    pub const SASL_CHALLENGE: u64 = 0x42;
    pub const SASL_RESPONSE: u64 = 0x43;
    pub const SASL_OUTCOME: u64 = 0x44;

    // Message sections
    pub const HEADER: u64 = 0x70;
    pub const DELIVERY_ANNOTATIONS: u64 = 0x71;
    pub const MESSAGE_ANNOTATIONS: u64 = 0x72;
    pub const PROPERTIES: u64 = 0x73;
    pub const APPLICATION_PROPERTIES: u64 = 0x74;
    pub const DATA: u64 = 0x75;
    pub const AMQP_SEQUENCE: u64 = 0x76;
    pub const AMQP_VALUE: u64 = 0x77;
    pub const FOOTER: u64 = 0x78;
}

/// AMQP 1.0 standard error condition symbols.
pub mod error_condition {
    pub const INTERNAL_ERROR: &str = "amqp:internal-error";
    pub const NOT_FOUND: &str = "amqp:not-found";
    pub const UNAUTHORIZED_ACCESS: &str = "amqp:unauthorized-access";
    pub const DECODE_ERROR: &str = "amqp:decode-error";
    pub const RESOURCE_LIMIT_EXCEEDED: &str = "amqp:resource-limit-exceeded";
    pub const NOT_ALLOWED: &str = "amqp:not-allowed";
    pub const INVALID_FIELD: &str = "amqp:invalid-field";
    pub const NOT_IMPLEMENTED: &str = "amqp:not-implemented";
    pub const RESOURCE_LOCKED: &str = "amqp:resource-locked";
    pub const PRECONDITION_FAILED: &str = "amqp:precondition-failed";
    pub const RESOURCE_DELETED: &str = "amqp:resource-deleted";
    pub const ILLEGAL_STATE: &str = "amqp:illegal-state";
    pub const FRAME_SIZE_TOO_SMALL: &str = "amqp:frame-size-too-small";
    pub const CONNECTION_FORCED: &str = "amqp:connection:forced";
    pub const FRAMING_ERROR: &str = "amqp:connection:framing-error";
    pub const HANDLE_IN_USE: &str = "amqp:session:handle-in-use";
    pub const ERRANT_LINK: &str = "amqp:session:errant-link";
}

fn trim_trailing_nulls(fields: &mut Vec<Value>) {
    while fields.last().is_some_and(Value::is_null) {
        fields.pop();
    }
}

fn field_at(fields: &[Value], idx: usize) -> Option<&Value> {
    fields.get(idx).filter(|v| !v.is_null())
}

fn match_descriptor(desc: &Value, code: u64, sym: &str) -> bool {
    match desc {
        Value::Ulong(n) => *n == code,
        Value::Symbol(s) | Value::String(s) => s == sym,
        _ => false,
    }
}

fn expect_described(val: &Value) -> Result<(&Value, &Value)> {
    match val {
        Value::Described(desc, inner) => Ok((desc.as_ref(), inner.as_ref())),
        _ => Err(RustMqError::Protocol(
            "AMQP 1.0 expected described value".into(),
        )),
    }
}

fn expect_list<'a>(val: &'a Value, ctx: &str) -> Result<&'a [Value]> {
    val.as_list()
        .ok_or_else(|| RustMqError::Protocol(format!("AMQP 1.0 expected list for {ctx}")))
}

// =========================================================================
// AMQP 1.0 Error (0x1d)
// =========================================================================

#[derive(Debug, Clone, PartialEq)]
pub struct Amqp10Error {
    pub condition: String,
    pub description: Option<String>,
    pub info: Option<Vec<(Value, Value)>>,
}

impl Amqp10Error {
    pub fn new(condition: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            condition: condition.into(),
            description: Some(description.into()),
            info: None,
        }
    }

    pub fn from_rmq_error(err: &AmqpError) -> Self {
        let cond = match err.code {
            reply_code::ACCESS_REFUSED => error_condition::UNAUTHORIZED_ACCESS,
            reply_code::NOT_FOUND | reply_code::INVALID_PATH => error_condition::NOT_FOUND,
            reply_code::RESOURCE_LOCKED => error_condition::RESOURCE_LOCKED,
            reply_code::PRECONDITION_FAILED => error_condition::PRECONDITION_FAILED,
            reply_code::NOT_ALLOWED => error_condition::NOT_ALLOWED,
            reply_code::NOT_IMPLEMENTED => error_condition::NOT_IMPLEMENTED,
            reply_code::CONNECTION_FORCED => error_condition::CONNECTION_FORCED,
            reply_code::RESOURCE_ERROR | reply_code::CONTENT_TOO_LARGE => {
                error_condition::RESOURCE_LIMIT_EXCEEDED
            }
            _ => error_condition::INTERNAL_ERROR,
        };
        Self::new(cond, err.text.clone())
    }

    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            Value::Symbol(self.condition.clone()),
            self.description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone())),
            self.info
                .as_ref()
                .map_or(Value::Null, |m| Value::Map(m.clone())),
        ];
        trim_trailing_nulls(&mut fields);
        Value::described_ulong(descriptor::ERROR, Value::List(fields))
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        if !match_descriptor(desc, descriptor::ERROR, "amqp:error:list") {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 expected error descriptor 0x1d".into(),
            ));
        }
        let fields = expect_list(inner, "Error")?;
        let condition = field_at(fields, 0)
            .and_then(Value::as_str)
            .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Error missing condition".into()))?
            .to_owned();
        let description = field_at(fields, 1)
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let info = field_at(fields, 2)
            .and_then(Value::as_map)
            .map(<[(Value, Value)]>::to_vec);
        Ok(Self {
            condition,
            description,
            info,
        })
    }
}

// =========================================================================
// SASL Performatives (0x40..=0x44)
// =========================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SaslCode {
    Ok = 0,
    Auth = 1,
    Sys = 2,
    SysPerm = 3,
    SysTemp = 4,
}

impl SaslCode {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Ok),
            1 => Ok(Self::Auth),
            2 => Ok(Self::Sys),
            3 => Ok(Self::SysPerm),
            4 => Ok(Self::SysTemp),
            other => Err(RustMqError::Protocol(format!(
                "AMQP 1.0 invalid SASL outcome code {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SaslPerformative {
    Mechanisms {
        mechanisms: Vec<String>,
    },
    Init {
        mechanism: String,
        initial_response: Option<Bytes>,
        hostname: Option<String>,
    },
    Challenge {
        challenge: Bytes,
    },
    Response {
        response: Bytes,
    },
    Outcome {
        code: SaslCode,
        additional_data: Option<Bytes>,
    },
}

impl SaslPerformative {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Mechanisms { mechanisms } => {
                let arr = Value::Array(
                    mechanisms
                        .iter()
                        .map(|m| Value::Symbol(m.clone()))
                        .collect(),
                );
                Value::described_ulong(descriptor::SASL_MECHANISMS, Value::List(vec![arr]))
            }
            Self::Init {
                mechanism,
                initial_response,
                hostname,
            } => {
                let mut fields = vec![
                    Value::Symbol(mechanism.clone()),
                    initial_response
                        .as_ref()
                        .map_or(Value::Null, |b| Value::Binary(b.clone())),
                    hostname
                        .as_ref()
                        .map_or(Value::Null, |h| Value::String(h.clone())),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::SASL_INIT, Value::List(fields))
            }
            Self::Challenge { challenge } => Value::described_ulong(
                descriptor::SASL_CHALLENGE,
                Value::List(vec![Value::Binary(challenge.clone())]),
            ),
            Self::Response { response } => Value::described_ulong(
                descriptor::SASL_RESPONSE,
                Value::List(vec![Value::Binary(response.clone())]),
            ),
            Self::Outcome {
                code,
                additional_data,
            } => {
                let mut fields = vec![
                    Value::Ubyte(*code as u8),
                    additional_data
                        .as_ref()
                        .map_or(Value::Null, |b| Value::Binary(b.clone())),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::SASL_OUTCOME, Value::List(fields))
            }
        }
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        let fields = expect_list(inner, "SaslPerformative")?;

        if match_descriptor(desc, descriptor::SASL_MECHANISMS, "amqp:sasl-mechanisms:list") {
            let mechanisms = field_at(fields, 0)
                .and_then(Value::as_symbol_list)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 SaslMechanisms missing mechanisms".into())
                })?;
            Ok(Self::Mechanisms { mechanisms })
        } else if match_descriptor(desc, descriptor::SASL_INIT, "amqp:sasl-init:list") {
            let mechanism = field_at(fields, 0)
                .and_then(Value::as_str)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 SaslInit missing mechanism".into()))?
                .to_owned();
            let initial_response = field_at(fields, 1).and_then(Value::as_bytes).cloned();
            let hostname = field_at(fields, 2)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            Ok(Self::Init {
                mechanism,
                initial_response,
                hostname,
            })
        } else if match_descriptor(desc, descriptor::SASL_CHALLENGE, "amqp:sasl-challenge:list") {
            let challenge = field_at(fields, 0)
                .and_then(Value::as_bytes)
                .cloned()
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 SaslChallenge missing challenge".into())
                })?;
            Ok(Self::Challenge { challenge })
        } else if match_descriptor(desc, descriptor::SASL_RESPONSE, "amqp:sasl-response:list") {
            let response = field_at(fields, 0)
                .and_then(Value::as_bytes)
                .cloned()
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 SaslResponse missing response".into())
                })?;
            Ok(Self::Response { response })
        } else if match_descriptor(desc, descriptor::SASL_OUTCOME, "amqp:sasl-outcome:list") {
            let code_raw = field_at(fields, 0)
                .and_then(Value::as_u8)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 SaslOutcome missing code".into()))?;
            let additional_data = field_at(fields, 1).and_then(Value::as_bytes).cloned();
            Ok(Self::Outcome {
                code: SaslCode::from_u8(code_raw)?,
                additional_data,
            })
        } else {
            Err(RustMqError::Protocol(format!(
                "AMQP 1.0 unknown SASL performative descriptor: {desc:?}"
            )))
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(64);
        encode_value(&self.to_value(), &mut buf)?;
        Ok(buf.freeze())
    }

    pub fn decode(mut bytes: &[u8]) -> Result<Self> {
        let val = decode_value(&mut bytes)?;
        Self::from_value(&val)
    }
}

// =========================================================================
// Source (0x28), Target (0x29), DeliveryState (0x23..=0x27)
// =========================================================================

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Source {
    pub address: Option<String>,
    pub durable: u32,
    pub expiry_policy: Option<String>,
    pub timeout: u32,
    pub dynamic: bool,
    pub distribution_mode: Option<String>,
    pub capabilities: Vec<String>,
}

impl Source {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            self.address
                .as_ref()
                .map_or(Value::Null, |a| Value::String(a.clone())),
            if self.durable == 0 {
                Value::Null
            } else {
                Value::Uint(self.durable)
            },
            self.expiry_policy
                .as_ref()
                .map_or(Value::Null, |s| Value::Symbol(s.clone())),
            if self.timeout == 0 {
                Value::Null
            } else {
                Value::Uint(self.timeout)
            },
            if !self.dynamic {
                Value::Null
            } else {
                Value::Bool(true)
            },
            Value::Null, // dynamic-node-properties
            self.distribution_mode
                .as_ref()
                .map_or(Value::Null, |s| Value::Symbol(s.clone())),
            Value::Null, // filter
            Value::Null, // default-outcome
            Value::Null, // outcomes
            if self.capabilities.is_empty() {
                Value::Null
            } else {
                Value::Array(
                    self.capabilities
                        .iter()
                        .map(|c| Value::Symbol(c.clone()))
                        .collect(),
                )
            },
        ];
        trim_trailing_nulls(&mut fields);
        Value::described_ulong(descriptor::SOURCE, Value::List(fields))
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        if !match_descriptor(desc, descriptor::SOURCE, "amqp:source:list") {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 expected Source descriptor 0x28".into(),
            ));
        }
        let fields = expect_list(inner, "Source")?;
        Ok(Self {
            address: field_at(fields, 0)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            durable: field_at(fields, 1).and_then(Value::as_u32).unwrap_or(0),
            expiry_policy: field_at(fields, 2)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            timeout: field_at(fields, 3).and_then(Value::as_u32).unwrap_or(0),
            dynamic: field_at(fields, 4).and_then(Value::as_bool).unwrap_or(false),
            distribution_mode: field_at(fields, 6)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            capabilities: field_at(fields, 10)
                .and_then(Value::as_symbol_list)
                .unwrap_or_default(),
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Target {
    pub address: Option<String>,
    pub durable: u32,
    pub expiry_policy: Option<String>,
    pub timeout: u32,
    pub dynamic: bool,
    pub capabilities: Vec<String>,
}

impl Target {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            self.address
                .as_ref()
                .map_or(Value::Null, |a| Value::String(a.clone())),
            if self.durable == 0 {
                Value::Null
            } else {
                Value::Uint(self.durable)
            },
            self.expiry_policy
                .as_ref()
                .map_or(Value::Null, |s| Value::Symbol(s.clone())),
            if self.timeout == 0 {
                Value::Null
            } else {
                Value::Uint(self.timeout)
            },
            if !self.dynamic {
                Value::Null
            } else {
                Value::Bool(true)
            },
            Value::Null, // dynamic-node-properties
            if self.capabilities.is_empty() {
                Value::Null
            } else {
                Value::Array(
                    self.capabilities
                        .iter()
                        .map(|c| Value::Symbol(c.clone()))
                        .collect(),
                )
            },
        ];
        trim_trailing_nulls(&mut fields);
        Value::described_ulong(descriptor::TARGET, Value::List(fields))
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        if !match_descriptor(desc, descriptor::TARGET, "amqp:target:list") {
            return Err(RustMqError::Protocol(
                "AMQP 1.0 expected Target descriptor 0x29".into(),
            ));
        }
        let fields = expect_list(inner, "Target")?;
        Ok(Self {
            address: field_at(fields, 0)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            durable: field_at(fields, 1).and_then(Value::as_u32).unwrap_or(0),
            expiry_policy: field_at(fields, 2)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            timeout: field_at(fields, 3).and_then(Value::as_u32).unwrap_or(0),
            dynamic: field_at(fields, 4).and_then(Value::as_bool).unwrap_or(false),
            capabilities: field_at(fields, 6)
                .and_then(Value::as_symbol_list)
                .unwrap_or_default(),
        })
    }

    /// Returns `true` if `val` carries an AMQP 1.0 transaction `Coordinator` (`0x30`) descriptor.
    pub fn is_coordinator_value(val: &Value) -> bool {
        expect_described(val).is_ok_and(|(desc, _)| {
            match_descriptor(desc, descriptor::COORDINATOR, "amqp:coordinator:list")
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    Received {
        section_number: u32,
        section_offset: u64,
    },
    Accepted,
    Rejected {
        error: Option<Amqp10Error>,
    },
    Released,
    Modified {
        delivery_failed: Option<bool>,
        undeliverable_here: Option<bool>,
        message_annotations: Option<Vec<(Value, Value)>>,
    },
}

impl DeliveryState {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Received {
                section_number,
                section_offset,
            } => Value::described_ulong(
                descriptor::RECEIVED,
                Value::List(vec![
                    Value::Uint(*section_number),
                    Value::Ulong(*section_offset),
                ]),
            ),
            Self::Accepted => Value::described_ulong(descriptor::ACCEPTED, Value::List(Vec::new())),
            Self::Rejected { error } => {
                let mut fields = vec![error.as_ref().map_or(Value::Null, Amqp10Error::to_value)];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::REJECTED, Value::List(fields))
            }
            Self::Released => Value::described_ulong(descriptor::RELEASED, Value::List(Vec::new())),
            Self::Modified {
                delivery_failed,
                undeliverable_here,
                message_annotations,
            } => {
                let mut fields = vec![
                    delivery_failed.map_or(Value::Null, Value::Bool),
                    undeliverable_here.map_or(Value::Null, Value::Bool),
                    message_annotations
                        .as_ref()
                        .map_or(Value::Null, |m| Value::Map(m.clone())),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::MODIFIED, Value::List(fields))
            }
        }
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        let fields = expect_list(inner, "DeliveryState")?;

        if match_descriptor(desc, descriptor::RECEIVED, "amqp:received:list") {
            let section_number = field_at(fields, 0)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Received missing section-number".into())
                })?;
            let section_offset = field_at(fields, 1)
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Received missing section-offset".into())
                })?;
            Ok(Self::Received {
                section_number,
                section_offset,
            })
        } else if match_descriptor(desc, descriptor::ACCEPTED, "amqp:accepted:list") {
            Ok(Self::Accepted)
        } else if match_descriptor(desc, descriptor::REJECTED, "amqp:rejected:list") {
            let error = field_at(fields, 0)
                .map(Amqp10Error::from_value)
                .transpose()?;
            Ok(Self::Rejected { error })
        } else if match_descriptor(desc, descriptor::RELEASED, "amqp:released:list") {
            Ok(Self::Released)
        } else if match_descriptor(desc, descriptor::MODIFIED, "amqp:modified:list") {
            let delivery_failed = field_at(fields, 0).and_then(Value::as_bool);
            let undeliverable_here = field_at(fields, 1).and_then(Value::as_bool);
            let message_annotations = field_at(fields, 2)
                .and_then(Value::as_map)
                .map(<[(Value, Value)]>::to_vec);
            Ok(Self::Modified {
                delivery_failed,
                undeliverable_here,
                message_annotations,
            })
        } else {
            Err(RustMqError::Protocol(format!(
                "AMQP 1.0 unknown DeliveryState descriptor: {desc:?}"
            )))
        }
    }
}

// =========================================================================
// AMQP 1.0 Transport Performatives (0x10..=0x18)
// =========================================================================

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Open {
    pub container_id: String,
    pub hostname: Option<String>,
    pub max_frame_size: Option<u32>,
    pub channel_max: Option<u16>,
    pub idle_time_out: Option<u32>,
    pub offered_capabilities: Vec<String>,
    pub desired_capabilities: Vec<String>,
    pub properties: Option<Vec<(Value, Value)>>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Begin {
    pub remote_channel: Option<u16>,
    pub next_outgoing_id: u32,
    pub incoming_window: u32,
    pub outgoing_window: u32,
    pub handle_max: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Attach {
    pub name: String,
    pub handle: u32,
    /// `false` = sender, `true` = receiver.
    pub role: bool,
    pub snd_settle_mode: Option<u8>,
    pub rcv_settle_mode: Option<u8>,
    pub source: Option<Source>,
    pub target: Option<Target>,
    /// True when the peer's `Attach.target` carried an AMQP 1.0 `Coordinator` (`0x30`) descriptor.
    pub target_is_coordinator: bool,
    pub incomplete_unsettled: bool,
    pub initial_delivery_count: Option<u32>,
    pub max_message_size: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flow {
    pub next_incoming_id: Option<u32>,
    pub incoming_window: u32,
    pub next_outgoing_id: u32,
    pub outgoing_window: u32,
    pub handle: Option<u32>,
    pub delivery_count: Option<u32>,
    pub link_credit: Option<u32>,
    pub available: Option<u32>,
    pub drain: bool,
    pub echo: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Transfer {
    pub handle: u32,
    pub delivery_id: Option<u32>,
    pub delivery_tag: Option<Bytes>,
    pub message_format: Option<u32>,
    pub settled: Option<bool>,
    pub more: bool,
    pub rcv_settle_mode: Option<u8>,
    pub state: Option<DeliveryState>,
    pub resume: bool,
    pub aborted: bool,
    pub batchable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Disposition {
    /// `false` = sender, `true` = receiver.
    pub role: bool,
    pub first: u32,
    pub last: Option<u32>,
    pub settled: bool,
    pub state: Option<DeliveryState>,
    pub batchable: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Detach {
    pub handle: u32,
    pub closed: bool,
    pub error: Option<Amqp10Error>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct End {
    pub error: Option<Amqp10Error>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Close {
    pub error: Option<Amqp10Error>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Performative {
    Open(Open),
    Begin(Begin),
    Attach(Attach),
    Flow(Flow),
    Transfer(Transfer),
    Disposition(Disposition),
    Detach(Detach),
    End(End),
    Close(Close),
}

impl Performative {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Open(o) => {
                let mut fields = vec![
                    Value::String(o.container_id.clone()),
                    o.hostname
                        .as_ref()
                        .map_or(Value::Null, |h| Value::String(h.clone())),
                    o.max_frame_size.map_or(Value::Null, Value::Uint),
                    o.channel_max.map_or(Value::Null, Value::Ushort),
                    o.idle_time_out.map_or(Value::Null, Value::Uint),
                    Value::Null, // outgoing-locales
                    Value::Null, // incoming-locales
                    if o.offered_capabilities.is_empty() {
                        Value::Null
                    } else {
                        Value::Array(
                            o.offered_capabilities
                                .iter()
                                .map(|s| Value::Symbol(s.clone()))
                                .collect(),
                        )
                    },
                    if o.desired_capabilities.is_empty() {
                        Value::Null
                    } else {
                        Value::Array(
                            o.desired_capabilities
                                .iter()
                                .map(|s| Value::Symbol(s.clone()))
                                .collect(),
                        )
                    },
                    o.properties
                        .as_ref()
                        .map_or(Value::Null, |p| Value::Map(p.clone())),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::OPEN, Value::List(fields))
            }
            Self::Begin(b) => {
                let mut fields = vec![
                    b.remote_channel.map_or(Value::Null, Value::Ushort),
                    Value::Uint(b.next_outgoing_id),
                    Value::Uint(b.incoming_window),
                    Value::Uint(b.outgoing_window),
                    b.handle_max.map_or(Value::Null, Value::Uint),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::BEGIN, Value::List(fields))
            }
            Self::Attach(a) => {
                let mut fields = vec![
                    Value::String(a.name.clone()),
                    Value::Uint(a.handle),
                    Value::Bool(a.role),
                    a.snd_settle_mode.map_or(Value::Null, Value::Ubyte),
                    a.rcv_settle_mode.map_or(Value::Null, Value::Ubyte),
                    a.source.as_ref().map_or(Value::Null, Source::to_value),
                    a.target.as_ref().map_or(Value::Null, Target::to_value),
                    Value::Null, // unsettled
                    if a.incomplete_unsettled {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                    a.initial_delivery_count.map_or(Value::Null, Value::Uint),
                    a.max_message_size.map_or(Value::Null, Value::Ulong),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::ATTACH, Value::List(fields))
            }
            Self::Flow(f) => {
                let mut fields = vec![
                    f.next_incoming_id.map_or(Value::Null, Value::Uint),
                    Value::Uint(f.incoming_window),
                    Value::Uint(f.next_outgoing_id),
                    Value::Uint(f.outgoing_window),
                    f.handle.map_or(Value::Null, Value::Uint),
                    f.delivery_count.map_or(Value::Null, Value::Uint),
                    f.link_credit.map_or(Value::Null, Value::Uint),
                    f.available.map_or(Value::Null, Value::Uint),
                    if f.drain { Value::Bool(true) } else { Value::Null },
                    if f.echo { Value::Bool(true) } else { Value::Null },
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::FLOW, Value::List(fields))
            }
            Self::Transfer(t) => {
                let mut fields = vec![
                    Value::Uint(t.handle),
                    t.delivery_id.map_or(Value::Null, Value::Uint),
                    t.delivery_tag
                        .as_ref()
                        .map_or(Value::Null, |b| Value::Binary(b.clone())),
                    t.message_format.map_or(Value::Null, Value::Uint),
                    t.settled.map_or(Value::Null, Value::Bool),
                    if t.more { Value::Bool(true) } else { Value::Null },
                    t.rcv_settle_mode.map_or(Value::Null, Value::Ubyte),
                    t.state.as_ref().map_or(Value::Null, DeliveryState::to_value),
                    if t.resume {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                    if t.aborted {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                    if t.batchable {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::TRANSFER, Value::List(fields))
            }
            Self::Disposition(d) => {
                let mut fields = vec![
                    Value::Bool(d.role),
                    Value::Uint(d.first),
                    d.last.map_or(Value::Null, Value::Uint),
                    if d.settled {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                    d.state.as_ref().map_or(Value::Null, DeliveryState::to_value),
                    if d.batchable {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::DISPOSITION, Value::List(fields))
            }
            Self::Detach(d) => {
                let mut fields = vec![
                    Value::Uint(d.handle),
                    if d.closed {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                    d.error.as_ref().map_or(Value::Null, Amqp10Error::to_value),
                ];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::DETACH, Value::List(fields))
            }
            Self::End(e) => {
                let mut fields = vec![e.error.as_ref().map_or(Value::Null, Amqp10Error::to_value)];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::END, Value::List(fields))
            }
            Self::Close(c) => {
                let mut fields = vec![c.error.as_ref().map_or(Value::Null, Amqp10Error::to_value)];
                trim_trailing_nulls(&mut fields);
                Value::described_ulong(descriptor::CLOSE, Value::List(fields))
            }
        }
    }

    pub fn from_value(val: &Value) -> Result<Self> {
        let (desc, inner) = expect_described(val)?;
        let fields = expect_list(inner, "Performative")?;

        if match_descriptor(desc, descriptor::OPEN, "amqp:open:list") {
            let container_id = field_at(fields, 0)
                .and_then(Value::as_str)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Open missing container-id".into()))?
                .to_owned();
            Ok(Self::Open(Open {
                container_id,
                hostname: field_at(fields, 1)
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
                max_frame_size: field_at(fields, 2).and_then(Value::as_u32),
                channel_max: field_at(fields, 3).and_then(Value::as_u16),
                idle_time_out: field_at(fields, 4).and_then(Value::as_u32),
                offered_capabilities: field_at(fields, 7)
                    .and_then(Value::as_symbol_list)
                    .unwrap_or_default(),
                desired_capabilities: field_at(fields, 8)
                    .and_then(Value::as_symbol_list)
                    .unwrap_or_default(),
                properties: field_at(fields, 9)
                    .and_then(Value::as_map)
                    .map(<[(Value, Value)]>::to_vec),
            }))
        } else if match_descriptor(desc, descriptor::BEGIN, "amqp:begin:list") {
            let next_outgoing_id = field_at(fields, 1)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Begin missing next-outgoing-id".into())
                })?;
            let incoming_window = field_at(fields, 2)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Begin missing incoming-window".into())
                })?;
            let outgoing_window = field_at(fields, 3)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Begin missing outgoing-window".into())
                })?;
            Ok(Self::Begin(Begin {
                remote_channel: field_at(fields, 0).and_then(Value::as_u16),
                next_outgoing_id,
                incoming_window,
                outgoing_window,
                handle_max: field_at(fields, 4).and_then(Value::as_u32),
            }))
        } else if match_descriptor(desc, descriptor::ATTACH, "amqp:attach:list") {
            let name = field_at(fields, 0)
                .and_then(Value::as_str)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Attach missing name".into()))?
                .to_owned();
            let handle = field_at(fields, 1)
                .and_then(Value::as_u32)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Attach missing handle".into()))?;
            let role = field_at(fields, 2)
                .and_then(Value::as_bool)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Attach missing role".into()))?;
            let source = field_at(fields, 5).map(Source::from_value).transpose()?;
            let (target, target_is_coordinator) = match field_at(fields, 6) {
                Some(v) if Target::is_coordinator_value(v) => (None, true),
                Some(v) => (Some(Target::from_value(v)?), false),
                None => (None, false),
            };
            Ok(Self::Attach(Attach {
                name,
                handle,
                role,
                snd_settle_mode: field_at(fields, 3).and_then(Value::as_u8),
                rcv_settle_mode: field_at(fields, 4).and_then(Value::as_u8),
                source,
                target,
                target_is_coordinator,
                incomplete_unsettled: field_at(fields, 8)
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                initial_delivery_count: field_at(fields, 9).and_then(Value::as_u32),
                max_message_size: field_at(fields, 10).and_then(Value::as_u64),
            }))
        } else if match_descriptor(desc, descriptor::FLOW, "amqp:flow:list") {
            let incoming_window = field_at(fields, 1)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Flow missing incoming-window".into())
                })?;
            let next_outgoing_id = field_at(fields, 2)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Flow missing next-outgoing-id".into())
                })?;
            let outgoing_window = field_at(fields, 3)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Flow missing outgoing-window".into())
                })?;
            Ok(Self::Flow(Flow {
                next_incoming_id: field_at(fields, 0).and_then(Value::as_u32),
                incoming_window,
                next_outgoing_id,
                outgoing_window,
                handle: field_at(fields, 4).and_then(Value::as_u32),
                delivery_count: field_at(fields, 5).and_then(Value::as_u32),
                link_credit: field_at(fields, 6).and_then(Value::as_u32),
                available: field_at(fields, 7).and_then(Value::as_u32),
                drain: field_at(fields, 8).and_then(Value::as_bool).unwrap_or(false),
                echo: field_at(fields, 9).and_then(Value::as_bool).unwrap_or(false),
            }))
        } else if match_descriptor(desc, descriptor::TRANSFER, "amqp:transfer:list") {
            let handle = field_at(fields, 0)
                .and_then(Value::as_u32)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Transfer missing handle".into()))?;
            let state = field_at(fields, 7)
                .map(DeliveryState::from_value)
                .transpose()?;
            Ok(Self::Transfer(Transfer {
                handle,
                delivery_id: field_at(fields, 1).and_then(Value::as_u32),
                delivery_tag: field_at(fields, 2).and_then(Value::as_bytes).cloned(),
                message_format: field_at(fields, 3).and_then(Value::as_u32),
                settled: field_at(fields, 4).and_then(Value::as_bool),
                more: field_at(fields, 5).and_then(Value::as_bool).unwrap_or(false),
                rcv_settle_mode: field_at(fields, 6).and_then(Value::as_u8),
                state,
                resume: field_at(fields, 8).and_then(Value::as_bool).unwrap_or(false),
                aborted: field_at(fields, 9).and_then(Value::as_bool).unwrap_or(false),
                batchable: field_at(fields, 10)
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            }))
        } else if match_descriptor(desc, descriptor::DISPOSITION, "amqp:disposition:list") {
            let role = field_at(fields, 0)
                .and_then(Value::as_bool)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Disposition missing role".into()))?;
            let first = field_at(fields, 1)
                .and_then(Value::as_u32)
                .ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Disposition missing first".into())
                })?;
            let state = field_at(fields, 4)
                .map(DeliveryState::from_value)
                .transpose()?;
            Ok(Self::Disposition(Disposition {
                role,
                first,
                last: field_at(fields, 2).and_then(Value::as_u32),
                settled: field_at(fields, 3).and_then(Value::as_bool).unwrap_or(false),
                state,
                batchable: field_at(fields, 5).and_then(Value::as_bool).unwrap_or(false),
            }))
        } else if match_descriptor(desc, descriptor::DETACH, "amqp:detach:list") {
            let handle = field_at(fields, 0)
                .and_then(Value::as_u32)
                .ok_or_else(|| RustMqError::Protocol("AMQP 1.0 Detach missing handle".into()))?;
            let error = field_at(fields, 2)
                .map(Amqp10Error::from_value)
                .transpose()?;
            Ok(Self::Detach(Detach {
                handle,
                closed: field_at(fields, 1).and_then(Value::as_bool).unwrap_or(false),
                error,
            }))
        } else if match_descriptor(desc, descriptor::END, "amqp:end:list") {
            let error = field_at(fields, 0)
                .map(Amqp10Error::from_value)
                .transpose()?;
            Ok(Self::End(End { error }))
        } else if match_descriptor(desc, descriptor::CLOSE, "amqp:close:list") {
            let error = field_at(fields, 0)
                .map(Amqp10Error::from_value)
                .transpose()?;
            Ok(Self::Close(Close { error }))
        } else {
            Err(RustMqError::Protocol(format!(
                "AMQP 1.0 unknown transport performative descriptor: {desc:?}"
            )))
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(64);
        encode_value(&self.to_value(), &mut buf)?;
        Ok(buf.freeze())
    }

    /// Decode a transport performative and return `(performative, trailing_payload)`.
    pub fn decode_with_payload(body: &Bytes) -> Result<(Self, Bytes)> {
        let mut slice: &[u8] = body.as_ref();
        let val = decode_value(&mut slice)?;
        let consumed = body.len() - slice.len();
        let perf = Self::from_value(&val)?;
        Ok((perf, body.slice(consumed..)))
    }
}

// =========================================================================
// AMQP 1.0 Message Sections (0x70..=0x78)
// =========================================================================

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageHeader {
    pub durable: Option<bool>,
    pub priority: Option<u8>,
    pub ttl: Option<u32>,
    pub first_acquirer: Option<bool>,
    pub delivery_count: Option<u32>,
}

impl MessageHeader {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            self.durable.map_or(Value::Null, Value::Bool),
            self.priority.map_or(Value::Null, Value::Ubyte),
            self.ttl.map_or(Value::Null, Value::Uint),
            self.first_acquirer.map_or(Value::Null, Value::Bool),
            self.delivery_count.map_or(Value::Null, Value::Uint),
        ];
        trim_trailing_nulls(&mut fields);
        Value::described_ulong(descriptor::HEADER, Value::List(fields))
    }

    pub fn from_list(fields: &[Value]) -> Self {
        Self {
            durable: field_at(fields, 0).and_then(Value::as_bool),
            priority: field_at(fields, 1).and_then(Value::as_u8),
            ttl: field_at(fields, 2).and_then(Value::as_u32),
            first_acquirer: field_at(fields, 3).and_then(Value::as_bool),
            delivery_count: field_at(fields, 4).and_then(Value::as_u32),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageProperties {
    pub message_id: Option<Value>,
    pub user_id: Option<Bytes>,
    pub to: Option<String>,
    pub subject: Option<String>,
    pub reply_to: Option<String>,
    pub correlation_id: Option<Value>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub absolute_expiry_time: Option<i64>,
    pub creation_time: Option<i64>,
    pub group_id: Option<String>,
    pub group_sequence: Option<u32>,
    pub reply_to_group_id: Option<String>,
}

impl MessageProperties {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            self.message_id.clone().unwrap_or(Value::Null),
            self.user_id
                .as_ref()
                .map_or(Value::Null, |b| Value::Binary(b.clone())),
            self.to
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
            self.subject
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
            self.reply_to
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
            self.correlation_id.clone().unwrap_or(Value::Null),
            self.content_type
                .as_ref()
                .map_or(Value::Null, |s| Value::Symbol(s.clone())),
            self.content_encoding
                .as_ref()
                .map_or(Value::Null, |s| Value::Symbol(s.clone())),
            self.absolute_expiry_time
                .map_or(Value::Null, Value::Timestamp),
            self.creation_time.map_or(Value::Null, Value::Timestamp),
            self.group_id
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
            self.group_sequence.map_or(Value::Null, Value::Uint),
            self.reply_to_group_id
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
        ];
        trim_trailing_nulls(&mut fields);
        Value::described_ulong(descriptor::PROPERTIES, Value::List(fields))
    }

    pub fn from_list(fields: &[Value]) -> Self {
        Self {
            message_id: field_at(fields, 0).cloned(),
            user_id: field_at(fields, 1).and_then(Value::as_bytes).cloned(),
            to: field_at(fields, 2)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            subject: field_at(fields, 3)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            reply_to: field_at(fields, 4)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            correlation_id: field_at(fields, 5).cloned(),
            content_type: field_at(fields, 6)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            content_encoding: field_at(fields, 7)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            absolute_expiry_time: field_at(fields, 8).and_then(Value::as_i64),
            creation_time: field_at(fields, 9).and_then(Value::as_i64),
            group_id: field_at(fields, 10)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            group_sequence: field_at(fields, 11).and_then(Value::as_u32),
            reply_to_group_id: field_at(fields, 12)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MessageBody {
    Data(Vec<Bytes>),
    AmqpSequence(Vec<Vec<Value>>),
    AmqpValue(Value),
}

impl Default for MessageBody {
    fn default() -> Self {
        Self::Data(Vec::new())
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Amqp10Message {
    pub header: Option<MessageHeader>,
    pub delivery_annotations: Option<Vec<(Value, Value)>>,
    pub message_annotations: Option<Vec<(Value, Value)>>,
    pub properties: Option<MessageProperties>,
    pub application_properties: Option<Vec<(String, Value)>>,
    pub body: MessageBody,
    pub footer: Option<Vec<(Value, Value)>>,
}

impl Amqp10Message {
    /// Encode all present AMQP 1.0 message sections back-to-back.
    pub fn encode(&self) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(128);
        if let Some(h) = &self.header {
            encode_value(&h.to_value(), &mut buf)?;
        }
        if let Some(da) = &self.delivery_annotations {
            let val = Value::described_ulong(
                descriptor::DELIVERY_ANNOTATIONS,
                Value::Map(da.clone()),
            );
            encode_value(&val, &mut buf)?;
        }
        if let Some(ma) = &self.message_annotations {
            let val =
                Value::described_ulong(descriptor::MESSAGE_ANNOTATIONS, Value::Map(ma.clone()));
            encode_value(&val, &mut buf)?;
        }
        if let Some(p) = &self.properties {
            encode_value(&p.to_value(), &mut buf)?;
        }
        if let Some(ap) = &self.application_properties {
            let entries = ap
                .iter()
                .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                .collect();
            let val =
                Value::described_ulong(descriptor::APPLICATION_PROPERTIES, Value::Map(entries));
            encode_value(&val, &mut buf)?;
        }
        match &self.body {
            MessageBody::Data(chunks) => {
                if chunks.is_empty() {
                    let val = Value::described_ulong(descriptor::DATA, Value::Binary(Bytes::new()));
                    encode_value(&val, &mut buf)?;
                } else {
                    for chunk in chunks {
                        let val = Value::described_ulong(
                            descriptor::DATA,
                            Value::Binary(chunk.clone()),
                        );
                        encode_value(&val, &mut buf)?;
                    }
                }
            }
            MessageBody::AmqpSequence(seqs) => {
                for seq in seqs {
                    let val = Value::described_ulong(
                        descriptor::AMQP_SEQUENCE,
                        Value::List(seq.clone()),
                    );
                    encode_value(&val, &mut buf)?;
                }
            }
            MessageBody::AmqpValue(v) => {
                let val = Value::described_ulong(descriptor::AMQP_VALUE, v.clone());
                encode_value(&val, &mut buf)?;
            }
        }
        if let Some(ft) = &self.footer {
            let val = Value::described_ulong(descriptor::FOOTER, Value::Map(ft.clone()));
            encode_value(&val, &mut buf)?;
        }
        Ok(buf.freeze())
    }

    /// Decode an AMQP 1.0 message payload (sequence of described sections).
    pub fn decode(raw: &[u8]) -> Result<Self> {
        let sections = decode_all_values(raw)?;
        let mut msg = Self::default();
        let mut data_chunks: Vec<Bytes> = Vec::new();
        let mut seq_chunks: Vec<Vec<Value>> = Vec::new();
        let mut amqp_val: Option<Value> = None;

        for section in sections {
            let (desc, inner) = expect_described(&section)?;
            if match_descriptor(desc, descriptor::HEADER, "amqp:header:list") {
                let fields = expect_list(inner, "Header")?;
                msg.header = Some(MessageHeader::from_list(fields));
            } else if match_descriptor(
                desc,
                descriptor::DELIVERY_ANNOTATIONS,
                "amqp:delivery-annotations:map",
            ) {
                let map = inner.as_map().ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 DeliveryAnnotations expected map".into())
                })?;
                msg.delivery_annotations = Some(map.to_vec());
            } else if match_descriptor(
                desc,
                descriptor::MESSAGE_ANNOTATIONS,
                "amqp:message-annotations:map",
            ) {
                let map = inner.as_map().ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 MessageAnnotations expected map".into())
                })?;
                msg.message_annotations = Some(map.to_vec());
            } else if match_descriptor(desc, descriptor::PROPERTIES, "amqp:properties:list") {
                let fields = expect_list(inner, "Properties")?;
                msg.properties = Some(MessageProperties::from_list(fields));
            } else if match_descriptor(
                desc,
                descriptor::APPLICATION_PROPERTIES,
                "amqp:application-properties:map",
            ) {
                let map = inner.as_map().ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 ApplicationProperties expected map".into())
                })?;
                let mut entries = Vec::with_capacity(map.len());
                for (k, v) in map {
                    let key = k.as_str().ok_or_else(|| {
                        RustMqError::Protocol(
                            "AMQP 1.0 ApplicationProperties key must be string".into(),
                        )
                    })?;
                    entries.push((key.to_owned(), v.clone()));
                }
                msg.application_properties = Some(entries);
            } else if match_descriptor(desc, descriptor::DATA, "amqp:data:binary") {
                let bytes = inner.as_bytes().ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Data section expected binary".into())
                })?;
                data_chunks.push(bytes.clone());
            } else if match_descriptor(desc, descriptor::AMQP_SEQUENCE, "amqp:amqp-sequence:list") {
                let list = expect_list(inner, "AmqpSequence")?;
                seq_chunks.push(list.to_vec());
            } else if match_descriptor(desc, descriptor::AMQP_VALUE, "amqp:amqp-value:*") {
                amqp_val = Some(inner.clone());
            } else if match_descriptor(desc, descriptor::FOOTER, "amqp:footer:map") {
                let map = inner.as_map().ok_or_else(|| {
                    RustMqError::Protocol("AMQP 1.0 Footer expected map".into())
                })?;
                msg.footer = Some(map.to_vec());
            } else {
                return Err(RustMqError::Protocol(format!(
                    "AMQP 1.0 unknown message section descriptor: {desc:?}"
                )));
            }
        }

        if !data_chunks.is_empty() {
            msg.body = MessageBody::Data(data_chunks);
        } else if !seq_chunks.is_empty() {
            msg.body = MessageBody::AmqpSequence(seq_chunks);
        } else if let Some(v) = amqp_val {
            msg.body = MessageBody::AmqpValue(v);
        }
        Ok(msg)
    }

    /// Extract raw payload bytes from the message body section.
    pub fn body_bytes(&self) -> Result<Bytes> {
        match &self.body {
            MessageBody::Data(chunks) => {
                if chunks.is_empty() {
                    Ok(Bytes::new())
                } else if chunks.len() == 1 {
                    Ok(chunks[0].clone())
                } else {
                    let total: usize = chunks.iter().map(Bytes::len).sum();
                    let mut buf = BytesMut::with_capacity(total);
                    for c in chunks {
                        buf.extend_from_slice(c);
                    }
                    Ok(buf.freeze())
                }
            }
            MessageBody::AmqpValue(val) => match val {
                Value::Binary(b) => Ok(b.clone()),
                Value::String(s) | Value::Symbol(s) => Ok(Bytes::copy_from_slice(s.as_bytes())),
                Value::Null => Ok(Bytes::new()),
                other => {
                    let mut buf = BytesMut::new();
                    encode_value(other, &mut buf)?;
                    Ok(buf.freeze())
                }
            },
            MessageBody::AmqpSequence(seqs) => {
                let mut buf = BytesMut::new();
                for seq in seqs {
                    encode_value(&Value::List(seq.clone()), &mut buf)?;
                }
                Ok(buf.freeze())
            }
        }
    }

    /// Convert an inbound AMQP 1.0 message into `(BasicProperties, Bytes)` for `RabbitMqBroker`.
    pub fn to_broker_parts(&self) -> Result<(BasicProperties, Bytes)> {
        let mut props = BasicProperties::default();
        if let Some(h) = &self.header {
            if let Some(durable) = h.durable {
                props.delivery_mode = Some(if durable { 2 } else { 1 });
            }
            props.priority = h.priority;
            if let Some(ttl) = h.ttl {
                props.expiration = Some(ttl.to_string());
            }
        }
        if let Some(p) = &self.properties {
            props.message_id = p.message_id.as_ref().map(value_to_id_string);
            props.user_id = p
                .user_id
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned());
            props.reply_to = p.reply_to.clone();
            props.correlation_id = p.correlation_id.as_ref().map(value_to_id_string);
            props.content_type = p.content_type.clone();
            props.content_encoding = p.content_encoding.clone();
            props.kind = p.subject.clone();
            if let Some(ms) = p.creation_time
                && ms >= 0
            {
                props.timestamp = Some((ms as u64) / 1000);
            }
        }

        let mut headers = FieldTable::new();
        if let Some(ap) = &self.application_properties {
            for (k, v) in ap {
                headers.insert(k.clone(), value_to_field_value(v));
            }
        }
        if let Some(ma) = &self.message_annotations {
            for (k, v) in ma {
                if let Some(key) = k.as_str() {
                    headers
                        .entry(key.to_owned())
                        .or_insert_with(|| value_to_field_value(v));
                }
            }
        }
        if !headers.is_empty() {
            props.headers = Some(headers);
        }

        // Preserve non-Data AMQP 1.0 body sections (`AmqpValue` / `AmqpSequence`) for
        // RabbitMQ 4.0 native AMQP 1.0 fidelity while keeping `body` clean for AMQP 0-9-1.
        match &self.body {
            MessageBody::Data(_) => {}
            MessageBody::AmqpValue(val) => {
                let mut section = BytesMut::new();
                encode_value(
                    &Value::described_ulong(descriptor::AMQP_VALUE, val.clone()),
                    &mut section,
                )?;
                props.amqp10_body_section = Some(section.to_vec());
            }
            MessageBody::AmqpSequence(seqs) => {
                let mut section = BytesMut::new();
                for seq in seqs {
                    encode_value(
                        &Value::described_ulong(
                            descriptor::AMQP_SEQUENCE,
                            Value::List(seq.clone()),
                        ),
                        &mut section,
                    )?;
                }
                props.amqp10_body_section = Some(section.to_vec());
            }
        }

        let body = self.body_bytes()?;
        Ok((props, body))
    }

    /// Encode a broker `DeliveredMessage` into canonical AMQP 1.0 Message sections
    /// (`Header 0x70`, `Properties 0x73`, `ApplicationProperties 0x74`, `Data 0x75`).
    pub fn from_delivered(msg: &DeliveredMessage) -> Self {
        let delivery_count = msg
            .properties
            .headers
            .as_ref()
            .and_then(|h| h.get("x-delivery-count"))
            .and_then(FieldValue::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(u32::from(msg.redelivered));

        let header = MessageHeader {
            durable: Some(msg.properties.is_persistent()),
            priority: msg.properties.priority,
            ttl: msg
                .properties
                .expiration_ms()
                .and_then(|ms| u32::try_from(ms).ok()),
            first_acquirer: Some(!msg.redelivered),
            delivery_count: Some(delivery_count),
        };

        // OASIS AMQP 1.0 §3.2.4: `Properties.subject` is immutable end-to-end.
        // Preserve explicit `subject` (`properties.kind`) before falling back to AMQP routing_key.
        let subject = msg.properties.kind.clone().or_else(|| {
            (!msg.routing_key.is_empty()).then(|| msg.routing_key.clone())
        });

        let properties = MessageProperties {
            message_id: msg
                .properties
                .message_id
                .as_ref()
                .map(|s| Value::String(s.clone())),
            user_id: msg
                .properties
                .user_id
                .as_ref()
                .map(|s| Bytes::copy_from_slice(s.as_bytes())),
            to: None,
            subject,
            reply_to: msg.properties.reply_to.clone(),
            correlation_id: msg
                .properties
                .correlation_id
                .as_ref()
                .map(|s| Value::String(s.clone())),
            content_type: msg.properties.content_type.clone(),
            content_encoding: msg.properties.content_encoding.clone(),
            absolute_expiry_time: None,
            creation_time: msg
                .properties
                .timestamp
                .map(|secs| secs.saturating_mul(1000).min(i64::MAX as u64) as i64),
            group_id: None,
            group_sequence: None,
            reply_to_group_id: None,
        };

        // OASIS AMQP 1.0 §3.2.5 restricts `application-properties` (0x74) values to simple types
        // only (no map/list/array). Route compound headers (such as RabbitMQ `x-death` lists of
        // maps) to `message-annotations` (0x72) where arbitrary AMQP values are legal.
        let mut app_props = Vec::new();
        let mut msg_annotations = Vec::new();
        if let Some(tbl) = msg.properties.headers.as_ref() {
            for (k, fv) in tbl {
                let val = field_value_to_value(fv);
                if is_simple_amqp_value(&val) {
                    app_props.push((k.clone(), val));
                } else {
                    msg_annotations.push((Value::Symbol(k.clone()), val));
                }
            }
        }
        let application_properties = (!app_props.is_empty()).then_some(app_props);
        let message_annotations = (!msg_annotations.is_empty()).then_some(msg_annotations);

        let body = msg
            .properties
            .amqp10_body_section
            .as_deref()
            .and_then(|raw| Self::decode(raw).ok())
            .map(|decoded| decoded.body)
            .unwrap_or_else(|| MessageBody::Data(vec![msg.body.clone()]));

        Self {
            header: Some(header),
            delivery_annotations: None,
            message_annotations,
            properties: Some(properties),
            application_properties,
            body,
            footer: None,
        }
    }
}

fn is_simple_amqp_value(val: &Value) -> bool {
    !matches!(
        val,
        Value::List(_) | Value::Map(_) | Value::Array(_) | Value::Described(_, _)
    )
}

fn value_to_id_string(val: &Value) -> String {
    match val {
        Value::String(s) | Value::Symbol(s) => s.clone(),
        Value::Ulong(n) => n.to_string(),
        Value::Uint(n) => n.to_string(),
        Value::Uuid(bytes) => Uuid::from_bytes(*bytes).to_string(),
        Value::Binary(b) => String::from_utf8_lossy(b).into_owned(),
        other => format!("{other:?}"),
    }
}

pub fn value_to_field_value(val: &Value) -> FieldValue {
    match val {
        Value::Null => FieldValue::Void,
        Value::Bool(b) => FieldValue::Bool(*b),
        Value::Byte(v) => FieldValue::ShortShortInt(*v),
        Value::Ubyte(v) => FieldValue::ShortShortUint(*v),
        Value::Short(v) => FieldValue::ShortInt(*v),
        Value::Ushort(v) => FieldValue::ShortUint(*v),
        Value::Int(v) => FieldValue::LongInt(*v),
        Value::Uint(v) => FieldValue::LongUint(*v),
        Value::Long(v) => FieldValue::LongLongInt(*v),
        Value::Ulong(v) => match i64::try_from(*v) {
            Ok(signed) => FieldValue::LongLongInt(signed),
            Err(_) => FieldValue::LongString(v.to_string()),
        },
        Value::Float(v) => FieldValue::Float(*v),
        Value::Double(v) => FieldValue::Double(*v),
        Value::Char(c) => FieldValue::LongString(c.to_string()),
        // AMQP 1.0 timestamp is ms since Unix epoch; AMQP 0-9-1 FieldValue::Timestamp is seconds.
        Value::Timestamp(ms) => FieldValue::Timestamp(u64::try_from(*ms).unwrap_or(0) / 1000),
        Value::Uuid(u) => FieldValue::LongString(Uuid::from_bytes(*u).to_string()),
        Value::Binary(b) => FieldValue::ByteArray(b.to_vec()),
        Value::String(s) | Value::Symbol(s) => FieldValue::LongString(s.clone()),
        Value::List(items) | Value::Array(items) => {
            FieldValue::FieldArray(items.iter().map(value_to_field_value).collect())
        }
        Value::Map(entries) => {
            let mut tbl = FieldTable::new();
            for (k, v) in entries {
                let key = k
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| value_to_id_string(k));
                tbl.insert(key, value_to_field_value(v));
            }
            FieldValue::FieldTable(tbl)
        }
        Value::Described(_, inner) => value_to_field_value(inner),
    }
}

pub fn field_value_to_value(fv: &FieldValue) -> Value {
    match fv {
        FieldValue::Bool(b) => Value::Bool(*b),
        FieldValue::ShortShortInt(v) => Value::Byte(*v),
        FieldValue::ShortShortUint(v) => Value::Ubyte(*v),
        FieldValue::ShortInt(v) => Value::Short(*v),
        FieldValue::ShortUint(v) => Value::Ushort(*v),
        FieldValue::LongInt(v) => Value::Int(*v),
        FieldValue::LongUint(v) => Value::Uint(*v),
        FieldValue::LongLongInt(v) => Value::Long(*v),
        FieldValue::Float(v) => Value::Float(*v),
        FieldValue::Double(v) => Value::Double(*v),
        FieldValue::Decimal { scale, value } => {
            let denom = 10f64.powi(i32::from(*scale));
            Value::Double(f64::from(*value) / denom)
        }
        FieldValue::LongString(s) => Value::String(s.clone()),
        FieldValue::FieldArray(items) => {
            Value::List(items.iter().map(field_value_to_value).collect())
        }
        // AMQP 0-9-1 FieldValue::Timestamp is seconds; AMQP 1.0 timestamp is ms since Unix epoch.
        FieldValue::Timestamp(ts) => {
            Value::Timestamp(i64::try_from(ts.saturating_mul(1000)).unwrap_or(i64::MAX))
        }
        FieldValue::FieldTable(tbl) => Value::Map(
            tbl.iter()
                .map(|(k, v)| (Value::String(k.clone()), field_value_to_value(v)))
                .collect(),
        ),
        FieldValue::Void => Value::Null,
        FieldValue::ByteArray(bytes) => Value::Binary(Bytes::copy_from_slice(bytes)),
    }
}

// =========================================================================
// RabbitMQ 4.0 AMQP 1.0 Address & VHost Parsing
// =========================================================================

/// Parsed RabbitMQ 4.0 AMQP 1.0 terminus address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Amqp10Address {
    /// `/queues/{name}` or bare `{queue_name}`
    Queue(String),
    /// `/exchanges/{exchange}` or `/exchanges/{exchange}/{routing_key}`
    Exchange {
        exchange: String,
        routing_key: Option<String>,
    },
}

/// Parse RabbitMQ 4.0 vhost selector from `Open.hostname` (`vhost:<name>` -> `<name>`).
pub fn parse_vhost_hostname(hostname: Option<&str>, default_vhost: &str) -> String {
    if let Some(h) = hostname
        && let Some(vhost) = h.strip_prefix("vhost:")
    {
        if vhost.is_empty() {
            return default_vhost.to_owned();
        }
        return percent_decode(vhost);
    }
    default_vhost.to_owned()
}

/// Parse a RabbitMQ 4.0 AMQP 1.0 address (`/queues/{name}`, `/exchanges/{ex}[/{rk}]`, or bare `{queue}`).
pub fn parse_amqp10_address(addr: &str) -> Result<Amqp10Address> {
    if addr.is_empty() {
        return Err(RustMqError::Protocol("AMQP 1.0 empty terminus address".into()));
    }
    if let Some(rest) = addr
        .strip_prefix("/queues/")
        .or_else(|| addr.strip_prefix("/amq/queue/"))
        .or_else(|| addr.strip_prefix("/queue/"))
    {
        let name = percent_decode(rest);
        if name.is_empty() {
            return Err(RustMqError::Protocol(format!(
                "AMQP 1.0 empty queue name in address '{addr}'"
            )));
        }
        return Ok(Amqp10Address::Queue(name));
    }
    if let Some(rest) = addr
        .strip_prefix("/exchanges/")
        .or_else(|| addr.strip_prefix("/exchange/"))
    {
        let (ex_raw, rk_opt) = match rest.split_once('/') {
            Some((ex, rk)) => (ex, if rk.is_empty() { None } else { Some(percent_decode(rk)) }),
            None => (rest, None),
        };
        let decoded_ex = percent_decode(ex_raw);
        let exchange = if decoded_ex == "amq.default" {
            String::new()
        } else {
            decoded_ex
        };
        return Ok(Amqp10Address::Exchange {
            exchange,
            routing_key: rk_opt,
        });
    }
    if addr.starts_with('/') {
        return Err(RustMqError::Protocol(format!(
            "AMQP 1.0 unsupported address format '{addr}'"
        )));
    }
    Ok(Amqp10Address::Queue(addr.to_owned()))
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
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

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

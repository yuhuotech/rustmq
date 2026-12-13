use bytes::Bytes;
use rustmq_core_rmq::StreamOffsetSpec;

/// Default TCP port for the RabbitMQ Stream Binary Protocol.
pub const DEFAULT_STREAM_PORT: u16 = 5552;

/// Default maximum frame payload size (1 MiB, matching official RabbitMQ Stream).
pub const DEFAULT_FRAME_MAX: u32 = 1_048_576;

/// Default heartbeat interval in seconds.
pub const DEFAULT_HEARTBEAT_SECS: u32 = 60;

/// Protocol version 1 (baseline RabbitMQ Stream v1).
pub const PROTOCOL_VERSION_1: u16 = 1;

/// Protocol version 2 (e.g. `Publish` with filter value).
pub const PROTOCOL_VERSION_2: u16 = 2;

/// High bit set on command keys for response frames (`key | 0x8000`).
pub const RESPONSE_BIT: u16 = 0x8000;

/// Official RabbitMQ Stream command keys.
pub mod command_key {
    pub const DECLARE_PUBLISHER: u16 = 0x0001;
    pub const PUBLISH: u16 = 0x0002;
    pub const PUBLISH_CONFIRM: u16 = 0x0003;
    pub const PUBLISH_ERROR: u16 = 0x0004;
    pub const QUERY_PUBLISHER_SEQUENCE: u16 = 0x0005;
    pub const DELETE_PUBLISHER: u16 = 0x0006;
    pub const SUBSCRIBE: u16 = 0x0007;
    pub const DELIVER: u16 = 0x0008;
    pub const CREDIT: u16 = 0x0009;
    pub const STORE_OFFSET: u16 = 0x000a;
    pub const QUERY_OFFSET: u16 = 0x000b;
    pub const UNSUBSCRIBE: u16 = 0x000c;
    pub const CREATE: u16 = 0x000d;
    pub const DELETE: u16 = 0x000e;
    pub const METADATA: u16 = 0x000f;
    pub const METADATA_UPDATE: u16 = 0x0010;
    pub const PEER_PROPERTIES: u16 = 0x0011;
    pub const SASL_HANDSHAKE: u16 = 0x0012;
    pub const SASL_AUTHENTICATE: u16 = 0x0013;
    pub const TUNE: u16 = 0x0014;
    pub const OPEN: u16 = 0x0015;
    pub const CLOSE: u16 = 0x0016;
    pub const HEARTBEAT: u16 = 0x0017;
    pub const ROUTE: u16 = 0x0018;
    pub const PARTITIONS: u16 = 0x0019;
    pub const CONSUMER_UPDATE: u16 = 0x001a;
    pub const EXCHANGE_COMMAND_VERSIONS: u16 = 0x001b;
    pub const STREAM_STATS: u16 = 0x001c;
    pub const CREATE_SUPER_STREAM: u16 = 0x001d;
    pub const DELETE_SUPER_STREAM: u16 = 0x001e;

    /// Convert a request command key to its response command key (`key | 0x8000`).
    #[inline]
    pub const fn response(key: u16) -> u16 {
        key | super::RESPONSE_BIT
    }
}

/// Wire offset specification type identifiers for `Subscribe (0x0007)`.
pub mod offset_type {
    pub const FIRST: u16 = 0x0001;
    pub const LAST: u16 = 0x0002;
    pub const NEXT: u16 = 0x0003;
    pub const OFFSET: u16 = 0x0004;
    pub const TIMESTAMP: u16 = 0x0005;
}

/// Official RabbitMQ Stream response codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ResponseCode {
    Ok = 0x01,
    StreamDoesNotExist = 0x02,
    SubscriptionIdAlreadyExists = 0x03,
    SubscriptionIdDoesNotExist = 0x04,
    StreamAlreadyExists = 0x05,
    StreamNotAvailable = 0x06,
    SaslMechanismNotSupported = 0x07,
    AuthenticationFailure = 0x08,
    SaslError = 0x09,
    SaslChallenge = 0x0a,
    AuthenticationFailureLoopback = 0x0b,
    VirtualHostAccessFailure = 0x0c,
    UnknownFrame = 0x0d,
    FrameTooLarge = 0x0e,
    InternalError = 0x0f,
    AccessRefused = 0x10,
    PreconditionFailed = 0x11,
    PublisherDoesNotExist = 0x12,
    NoOffset = 0x13,
}

impl ResponseCode {
    #[inline]
    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    pub const fn from_u16(code: u16) -> Option<Self> {
        match code {
            0x01 => Some(Self::Ok),
            0x02 => Some(Self::StreamDoesNotExist),
            0x03 => Some(Self::SubscriptionIdAlreadyExists),
            0x04 => Some(Self::SubscriptionIdDoesNotExist),
            0x05 => Some(Self::StreamAlreadyExists),
            0x06 => Some(Self::StreamNotAvailable),
            0x07 => Some(Self::SaslMechanismNotSupported),
            0x08 => Some(Self::AuthenticationFailure),
            0x09 => Some(Self::SaslError),
            0x0a => Some(Self::SaslChallenge),
            0x0b => Some(Self::AuthenticationFailureLoopback),
            0x0c => Some(Self::VirtualHostAccessFailure),
            0x0d => Some(Self::UnknownFrame),
            0x0e => Some(Self::FrameTooLarge),
            0x0f => Some(Self::InternalError),
            0x10 => Some(Self::AccessRefused),
            0x11 => Some(Self::PreconditionFailed),
            0x12 => Some(Self::PublisherDoesNotExist),
            0x13 => Some(Self::NoOffset),
            _ => None,
        }
    }
}

/// Broker topology entry returned in `MetadataResponse (0x800f)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerInfo {
    pub reference: u16,
    pub host: String,
    pub port: u32,
}

/// Per-stream topology entry returned in `MetadataResponse (0x800f)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamMetadata {
    pub stream: String,
    pub code: ResponseCode,
    pub leader_ref: u16,
    pub replica_refs: Vec<u16>,
}

/// Single message entry (or Osiris sub-entry batch) inside a `Publish (0x0002)` command.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishMessage {
    pub publishing_id: u64,
    /// Present only for `Publish` version 2 (stream filtering).
    pub filter_value: Option<String>,
    /// Payload for a simple single-message entry (bit 31 = 0).
    pub data: Bytes,
    /// Decoded entries when received as an Osiris sub-entry batch (bit 31 = 1); empty for simple entries.
    pub sub_entries: Vec<Bytes>,
}

impl PublishMessage {
    /// Returns the slice of raw message payloads carried by this publish entry (1 for simple entries,
    /// N for sub-entry batches).
    pub fn payload_slice(&self) -> &[Bytes] {
        if self.sub_entries.is_empty() {
            std::slice::from_ref(&self.data)
        } else {
            &self.sub_entries
        }
    }
}

/// Per-message failure reported in `PublishError (0x0004)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishErrorEntry {
    pub publishing_id: u64,
    pub code: ResponseCode,
}

/// Command version range exchanged via `ExchangeCommandVersions (0x001b)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandVersion {
    pub key: u16,
    pub min_version: u16,
    pub max_version: u16,
}

/// Return the server's supported `(min_version, max_version)` for a command key.
pub const fn server_supported_version_range(key: u16) -> Option<(u16, u16)> {
    match key {
        command_key::PUBLISH => Some((PROTOCOL_VERSION_1, PROTOCOL_VERSION_2)),
        command_key::DECLARE_PUBLISHER
        | command_key::PUBLISH_CONFIRM
        | command_key::PUBLISH_ERROR
        | command_key::QUERY_PUBLISHER_SEQUENCE
        | command_key::DELETE_PUBLISHER
        | command_key::SUBSCRIBE
        | command_key::DELIVER
        | command_key::CREDIT
        | command_key::STORE_OFFSET
        | command_key::QUERY_OFFSET
        | command_key::UNSUBSCRIBE
        | command_key::CREATE
        | command_key::DELETE
        | command_key::METADATA
        | command_key::METADATA_UPDATE
        | command_key::PEER_PROPERTIES
        | command_key::SASL_HANDSHAKE
        | command_key::SASL_AUTHENTICATE
        | command_key::TUNE
        | command_key::OPEN
        | command_key::CLOSE
        | command_key::HEARTBEAT
        | command_key::ROUTE
        | command_key::PARTITIONS
        | command_key::EXCHANGE_COMMAND_VERSIONS
        | command_key::STREAM_STATS
        | command_key::CREATE_SUPER_STREAM
        | command_key::DELETE_SUPER_STREAM => Some((PROTOCOL_VERSION_1, PROTOCOL_VERSION_1)),
        _ => None,
    }
}

/// Typed representation of RabbitMQ Stream Binary Protocol commands & responses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamCommand {
    // 0x0001 / 0x8001
    DeclarePublisher {
        correlation_id: u32,
        publisher_id: u8,
        publisher_reference: String,
        stream: String,
    },
    DeclarePublisherResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x0002 / 0x0003 / 0x0004
    Publish {
        version: u16,
        publisher_id: u8,
        messages: Vec<PublishMessage>,
    },
    PublishConfirm {
        publisher_id: u8,
        publishing_ids: Vec<u64>,
    },
    PublishError {
        publisher_id: u8,
        errors: Vec<PublishErrorEntry>,
    },

    // 0x0005 / 0x8005
    QueryPublisherSequence {
        correlation_id: u32,
        publisher_reference: String,
        stream: String,
    },
    QueryPublisherSequenceResponse {
        correlation_id: u32,
        code: ResponseCode,
        sequence: u64,
    },

    // 0x0006 / 0x8006
    DeletePublisher {
        correlation_id: u32,
        publisher_id: u8,
    },
    DeletePublisherResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x0007 / 0x8007
    Subscribe {
        correlation_id: u32,
        subscription_id: u8,
        stream: String,
        offset: StreamOffsetSpec,
        credit: u16,
        properties: Vec<(String, String)>,
    },
    SubscribeResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x0008
    Deliver {
        subscription_id: u8,
        chunk: Bytes,
    },

    // 0x0009 / 0x8009
    Credit {
        subscription_id: u8,
        credit: u16,
    },
    CreditResponse {
        code: ResponseCode,
        subscription_id: u8,
    },

    // 0x000a
    StoreOffset {
        reference: String,
        stream: String,
        offset: u64,
    },

    // 0x000b / 0x800b
    QueryOffset {
        correlation_id: u32,
        reference: String,
        stream: String,
    },
    QueryOffsetResponse {
        correlation_id: u32,
        code: ResponseCode,
        offset: u64,
    },

    // 0x000c / 0x800c
    Unsubscribe {
        correlation_id: u32,
        subscription_id: u8,
    },
    UnsubscribeResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x000d / 0x800d
    Create {
        correlation_id: u32,
        stream: String,
        arguments: Vec<(String, String)>,
    },
    CreateResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x000e / 0x800e
    Delete {
        correlation_id: u32,
        stream: String,
    },
    DeleteResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x000f / 0x800f
    Metadata {
        correlation_id: u32,
        streams: Vec<String>,
    },
    MetadataResponse {
        correlation_id: u32,
        brokers: Vec<BrokerInfo>,
        streams: Vec<StreamMetadata>,
    },

    // 0x0010
    MetadataUpdate {
        code: ResponseCode,
        stream: String,
    },

    // 0x0011 / 0x8011
    PeerProperties {
        correlation_id: u32,
        properties: Vec<(String, String)>,
    },
    PeerPropertiesResponse {
        correlation_id: u32,
        code: ResponseCode,
        properties: Vec<(String, String)>,
    },

    // 0x0012 / 0x8012
    SaslHandshake {
        correlation_id: u32,
    },
    SaslHandshakeResponse {
        correlation_id: u32,
        code: ResponseCode,
        mechanisms: Vec<String>,
    },

    // 0x0013 / 0x8013
    SaslAuthenticate {
        correlation_id: u32,
        mechanism: String,
        sasl_opaque_data: Bytes,
    },
    SaslAuthenticateResponse {
        correlation_id: u32,
        code: ResponseCode,
        sasl_opaque_data: Option<Bytes>,
    },

    // 0x0014 / 0x8014
    Tune {
        frame_max: u32,
        heartbeat: u32,
    },
    TuneResponse {
        frame_max: u32,
        heartbeat: u32,
    },

    // 0x0015 / 0x8015
    Open {
        correlation_id: u32,
        virtual_host: String,
    },
    OpenResponse {
        correlation_id: u32,
        code: ResponseCode,
        connection_properties: Vec<(String, String)>,
    },

    // 0x0016 / 0x8016
    Close {
        correlation_id: u32,
        closing_code: u16,
        closing_reason: String,
    },
    CloseResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x0017
    Heartbeat,

    // 0x0018 / 0x8018
    Route {
        correlation_id: u32,
        routing_key: String,
        super_stream: String,
    },
    RouteResponse {
        correlation_id: u32,
        code: ResponseCode,
        streams: Vec<String>,
    },

    // 0x0019 / 0x8019
    Partitions {
        correlation_id: u32,
        super_stream: String,
    },
    PartitionsResponse {
        correlation_id: u32,
        code: ResponseCode,
        streams: Vec<String>,
    },

    // 0x001b / 0x801b
    ExchangeCommandVersions {
        correlation_id: u32,
        commands: Vec<CommandVersion>,
    },
    ExchangeCommandVersionsResponse {
        correlation_id: u32,
        code: ResponseCode,
        commands: Vec<CommandVersion>,
    },

    // 0x001c / 0x801c
    StreamStats {
        correlation_id: u32,
        stream: String,
    },
    StreamStatsResponse {
        correlation_id: u32,
        code: ResponseCode,
        stats: Vec<(String, i64)>,
    },

    // 0x001d / 0x801d
    CreateSuperStream {
        correlation_id: u32,
        name: String,
        partitions: Vec<String>,
        binding_keys: Vec<String>,
        arguments: Vec<(String, String)>,
    },
    CreateSuperStreamResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    // 0x001e / 0x801e
    DeleteSuperStream {
        correlation_id: u32,
        name: String,
    },
    DeleteSuperStreamResponse {
        correlation_id: u32,
        code: ResponseCode,
    },

    /// Fallback for unrecognized command keys so the server can cleanly respond with `UnknownFrame`.
    Unknown {
        key: u16,
        version: u16,
    },
}

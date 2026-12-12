//! STOMP 1.0 / 1.1 / 1.2 protocol adapter server (default port `61613`), directly backed by
//! `RabbitMqBroker` with RabbitMQ STOMP plugin destination, header, QoS, transaction, receipt,
//! and heartbeat semantics.

pub mod frame;
pub mod server;

pub use frame::{
    MAX_BODY_BYTES, MAX_HEADER_SECTION_BYTES, MAX_HEADERS, StompCommand, StompFrame,
    StompFrameDecoder, StompPacket, StompParseError, StompVersion, decode_header_value,
    encode_header_value, parse_frame, parse_frame_with_version, serialize_frame,
};
pub use server::{
    DEFAULT_STOMP_PORT, STOMP_SERVER_HEADER, StompDestination, handle_stomp_stream,
    start_stomp_server,
};

//! MQTT 3.1.1 & MQTT 5.0 protocol adapter server backed directly by `RabbitMqBroker`.

pub mod codec;
pub mod server;
pub mod topic;

pub use codec::{
    ConnAckPacket, ConnectDecodeError, ConnectPacket, DisconnectPacket, LastWill,
    MAX_PACKET_REMAINING_LEN, MAX_VARINT, MqttPacket, MqttProperties, PACKET_CONNACK,
    PACKET_CONNECT, PACKET_DISCONNECT, PACKET_PINGREQ, PACKET_PINGRESP, PACKET_PUBACK,
    PACKET_PUBCOMP, PACKET_PUBLISH, PACKET_PUBREC, PACKET_PUBREL, PACKET_SUBACK, PACKET_SUBSCRIBE,
    PACKET_UNSUBACK, PACKET_UNSUBSCRIBE, ProtocolVersion, PubAckLike, PublishPacket, QoS,
    SUBACK_FAILURE, SubAckPacket, SubscribeFilter, SubscribePacket, UnsubAckPacket,
    UnsubscribePacket, connack_v3, decode_packet, decode_varint, encode_packet,
    encode_packet_to_bytes, encode_varint, prop_id, read_packet_buffered, reason_v5,
    try_decode_connect, try_decode_packet, write_packet,
};
pub use server::{
    MQTT_EXCHANGE, MqttServerState, RetainedMessage, handle_mqtt_stream, mqtt_queue_name,
    parse_mqtt_credentials, start_mqtt_server, start_mqtt_server_with_state,
};
pub use topic::{
    amqp_routing_key_to_mqtt_topic, is_valid_topic_filter, is_valid_topic_name,
    mqtt_filter_to_amqp_binding_key, mqtt_topic_matches, mqtt_topic_to_amqp_routing_key,
};

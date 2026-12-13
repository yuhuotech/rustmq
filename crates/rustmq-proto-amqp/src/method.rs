use bytes::Bytes;
use rustmq_core_rmq::{AmqpError, FieldTable, RmqResult};

use crate::codec::{WireReader, WireWriter, pack_bits, unpack_bit};

pub const CLASS_CONNECTION: u16 = 10;
pub const CLASS_CHANNEL: u16 = 20;
pub const CLASS_EXCHANGE: u16 = 40;
pub const CLASS_QUEUE: u16 = 50;
pub const CLASS_BASIC: u16 = 60;
pub const CLASS_CONFIRM: u16 = 85;
pub const CLASS_TX: u16 = 90;

/// Strongly-typed AMQP 0-9-1 Method frames covering all 7 RabbitMQ classes.
#[derive(Debug, Clone, PartialEq)]
pub enum AmqpMethod {
    // --- Class 10: Connection ---
    ConnectionStart {
        version_major: u8,
        version_minor: u8,
        server_properties: FieldTable,
        mechanisms: String,
        locales: String,
    },
    ConnectionStartOk {
        client_properties: FieldTable,
        mechanism: String,
        response: Vec<u8>,
        locale: String,
    },
    ConnectionSecure {
        challenge: Vec<u8>,
    },
    ConnectionSecureOk {
        response: Vec<u8>,
    },
    ConnectionTune {
        channel_max: u16,
        frame_max: u32,
        heartbeat: u16,
    },
    ConnectionTuneOk {
        channel_max: u16,
        frame_max: u32,
        heartbeat: u16,
    },
    ConnectionOpen {
        virtual_host: String,
        reserved_1: String,
        reserved_2: bool,
    },
    ConnectionOpenOk {
        reserved_1: String,
    },
    ConnectionClose {
        reply_code: u16,
        reply_text: String,
        class_id: u16,
        method_id: u16,
    },
    ConnectionCloseOk,
    ConnectionBlocked {
        reason: String,
    },
    ConnectionUnblocked,

    // --- Class 20: Channel ---
    ChannelOpen {
        reserved_1: String,
    },
    ChannelOpenOk {
        reserved_1: Vec<u8>,
    },
    ChannelFlow {
        active: bool,
    },
    ChannelFlowOk {
        active: bool,
    },
    ChannelClose {
        reply_code: u16,
        reply_text: String,
        class_id: u16,
        method_id: u16,
    },
    ChannelCloseOk,

    // --- Class 40: Exchange ---
    ExchangeDeclare {
        reserved_1: u16,
        exchange: String,
        exchange_type: String,
        passive: bool,
        durable: bool,
        auto_delete: bool,
        internal: bool,
        nowait: bool,
        arguments: FieldTable,
    },
    ExchangeDeclareOk,
    ExchangeDelete {
        reserved_1: u16,
        exchange: String,
        if_unused: bool,
        nowait: bool,
    },
    ExchangeDeleteOk,
    ExchangeBind {
        reserved_1: u16,
        destination: String,
        source: String,
        routing_key: String,
        nowait: bool,
        arguments: FieldTable,
    },
    ExchangeBindOk,
    ExchangeUnbind {
        reserved_1: u16,
        destination: String,
        source: String,
        routing_key: String,
        nowait: bool,
        arguments: FieldTable,
    },
    ExchangeUnbindOk,

    // --- Class 50: Queue ---
    QueueDeclare {
        reserved_1: u16,
        queue: String,
        passive: bool,
        durable: bool,
        exclusive: bool,
        auto_delete: bool,
        nowait: bool,
        arguments: FieldTable,
    },
    QueueDeclareOk {
        queue: String,
        message_count: u32,
        consumer_count: u32,
    },
    QueueBind {
        reserved_1: u16,
        queue: String,
        exchange: String,
        routing_key: String,
        nowait: bool,
        arguments: FieldTable,
    },
    QueueBindOk,
    QueuePurge {
        reserved_1: u16,
        queue: String,
        nowait: bool,
    },
    QueuePurgeOk {
        message_count: u32,
    },
    QueueDelete {
        reserved_1: u16,
        queue: String,
        if_unused: bool,
        if_empty: bool,
        nowait: bool,
    },
    QueueDeleteOk {
        message_count: u32,
    },
    QueueUnbind {
        reserved_1: u16,
        queue: String,
        exchange: String,
        routing_key: String,
        arguments: FieldTable,
    },
    QueueUnbindOk,

    // --- Class 60: Basic ---
    BasicQos {
        prefetch_size: u32,
        prefetch_count: u16,
        global: bool,
    },
    BasicQosOk,
    BasicConsume {
        reserved_1: u16,
        queue: String,
        consumer_tag: String,
        no_local: bool,
        no_ack: bool,
        exclusive: bool,
        nowait: bool,
        arguments: FieldTable,
    },
    BasicConsumeOk {
        consumer_tag: String,
    },
    BasicCancel {
        consumer_tag: String,
        nowait: bool,
    },
    BasicCancelOk {
        consumer_tag: String,
    },
    BasicPublish {
        reserved_1: u16,
        exchange: String,
        routing_key: String,
        mandatory: bool,
        immediate: bool,
    },
    BasicReturn {
        reply_code: u16,
        reply_text: String,
        exchange: String,
        routing_key: String,
    },
    BasicDeliver {
        consumer_tag: String,
        delivery_tag: u64,
        redelivered: bool,
        exchange: String,
        routing_key: String,
    },
    BasicGet {
        reserved_1: u16,
        queue: String,
        no_ack: bool,
    },
    BasicGetOk {
        delivery_tag: u64,
        redelivered: bool,
        exchange: String,
        routing_key: String,
        message_count: u32,
    },
    BasicGetEmpty {
        reserved_1: String,
    },
    BasicAck {
        delivery_tag: u64,
        multiple: bool,
    },
    BasicReject {
        delivery_tag: u64,
        requeue: bool,
    },
    BasicRecoverAsync {
        requeue: bool,
    },
    BasicRecover {
        requeue: bool,
    },
    BasicRecoverOk,
    BasicNack {
        delivery_tag: u64,
        multiple: bool,
        requeue: bool,
    },

    // --- Class 85: Confirm ---
    ConfirmSelect {
        nowait: bool,
    },
    ConfirmSelectOk,

    // --- Class 90: Tx ---
    TxSelect,
    TxSelectOk,
    TxCommit,
    TxCommitOk,
    TxRollback,
    TxRollbackOk,
}

impl AmqpMethod {
    pub fn class_method_ids(&self) -> (u16, u16) {
        match self {
            Self::ConnectionStart { .. } => (CLASS_CONNECTION, 10),
            Self::ConnectionStartOk { .. } => (CLASS_CONNECTION, 11),
            Self::ConnectionSecure { .. } => (CLASS_CONNECTION, 20),
            Self::ConnectionSecureOk { .. } => (CLASS_CONNECTION, 21),
            Self::ConnectionTune { .. } => (CLASS_CONNECTION, 30),
            Self::ConnectionTuneOk { .. } => (CLASS_CONNECTION, 31),
            Self::ConnectionOpen { .. } => (CLASS_CONNECTION, 40),
            Self::ConnectionOpenOk { .. } => (CLASS_CONNECTION, 41),
            Self::ConnectionClose { .. } => (CLASS_CONNECTION, 50),
            Self::ConnectionCloseOk => (CLASS_CONNECTION, 51),
            Self::ConnectionBlocked { .. } => (CLASS_CONNECTION, 60),
            Self::ConnectionUnblocked => (CLASS_CONNECTION, 61),

            Self::ChannelOpen { .. } => (CLASS_CHANNEL, 10),
            Self::ChannelOpenOk { .. } => (CLASS_CHANNEL, 11),
            Self::ChannelFlow { .. } => (CLASS_CHANNEL, 20),
            Self::ChannelFlowOk { .. } => (CLASS_CHANNEL, 21),
            Self::ChannelClose { .. } => (CLASS_CHANNEL, 40),
            Self::ChannelCloseOk => (CLASS_CHANNEL, 41),

            Self::ExchangeDeclare { .. } => (CLASS_EXCHANGE, 10),
            Self::ExchangeDeclareOk => (CLASS_EXCHANGE, 11),
            Self::ExchangeDelete { .. } => (CLASS_EXCHANGE, 20),
            Self::ExchangeDeleteOk => (CLASS_EXCHANGE, 21),
            Self::ExchangeBind { .. } => (CLASS_EXCHANGE, 30),
            Self::ExchangeBindOk => (CLASS_EXCHANGE, 31),
            Self::ExchangeUnbind { .. } => (CLASS_EXCHANGE, 40),
            // RabbitMQ AMQP 0-9-1 E2E extension defines Exchange.Unbind-Ok as method 51 (not 41).
            Self::ExchangeUnbindOk => (CLASS_EXCHANGE, 51),

            Self::QueueDeclare { .. } => (CLASS_QUEUE, 10),
            Self::QueueDeclareOk { .. } => (CLASS_QUEUE, 11),
            Self::QueueBind { .. } => (CLASS_QUEUE, 20),
            Self::QueueBindOk => (CLASS_QUEUE, 21),
            Self::QueuePurge { .. } => (CLASS_QUEUE, 30),
            Self::QueuePurgeOk { .. } => (CLASS_QUEUE, 31),
            Self::QueueDelete { .. } => (CLASS_QUEUE, 40),
            Self::QueueDeleteOk { .. } => (CLASS_QUEUE, 41),
            Self::QueueUnbind { .. } => (CLASS_QUEUE, 50),
            Self::QueueUnbindOk => (CLASS_QUEUE, 51),

            Self::BasicQos { .. } => (CLASS_BASIC, 10),
            Self::BasicQosOk => (CLASS_BASIC, 11),
            Self::BasicConsume { .. } => (CLASS_BASIC, 20),
            Self::BasicConsumeOk { .. } => (CLASS_BASIC, 21),
            Self::BasicCancel { .. } => (CLASS_BASIC, 30),
            Self::BasicCancelOk { .. } => (CLASS_BASIC, 31),
            Self::BasicPublish { .. } => (CLASS_BASIC, 40),
            Self::BasicReturn { .. } => (CLASS_BASIC, 50),
            Self::BasicDeliver { .. } => (CLASS_BASIC, 60),
            Self::BasicGet { .. } => (CLASS_BASIC, 70),
            Self::BasicGetOk { .. } => (CLASS_BASIC, 71),
            Self::BasicGetEmpty { .. } => (CLASS_BASIC, 72),
            Self::BasicAck { .. } => (CLASS_BASIC, 80),
            Self::BasicReject { .. } => (CLASS_BASIC, 90),
            Self::BasicRecoverAsync { .. } => (CLASS_BASIC, 100),
            Self::BasicRecover { .. } => (CLASS_BASIC, 110),
            Self::BasicRecoverOk => (CLASS_BASIC, 111),
            Self::BasicNack { .. } => (CLASS_BASIC, 120),

            Self::ConfirmSelect { .. } => (CLASS_CONFIRM, 10),
            Self::ConfirmSelectOk => (CLASS_CONFIRM, 11),

            Self::TxSelect => (CLASS_TX, 10),
            Self::TxSelectOk => (CLASS_TX, 11),
            Self::TxCommit => (CLASS_TX, 20),
            Self::TxCommitOk => (CLASS_TX, 21),
            Self::TxRollback => (CLASS_TX, 30),
            Self::TxRollbackOk => (CLASS_TX, 31),
        }
    }

    pub fn encode(&self) -> Bytes {
        let (class_id, method_id) = self.class_method_ids();
        let mut w = WireWriter::with_capacity(64);
        w.write_u16(class_id);
        w.write_u16(method_id);

        match self {
            // Connection
            Self::ConnectionStart {
                version_major,
                version_minor,
                server_properties,
                mechanisms,
                locales,
            } => {
                w.write_u8(*version_major);
                w.write_u8(*version_minor);
                w.write_field_table(server_properties);
                w.write_long_str(mechanisms);
                w.write_long_str(locales);
            }
            Self::ConnectionStartOk {
                client_properties,
                mechanism,
                response,
                locale,
            } => {
                w.write_field_table(client_properties);
                w.write_short_str(mechanism);
                w.write_long_str_bytes(response);
                w.write_short_str(locale);
            }
            Self::ConnectionSecure { challenge } => w.write_long_str_bytes(challenge),
            Self::ConnectionSecureOk { response } => w.write_long_str_bytes(response),
            Self::ConnectionTune {
                channel_max,
                frame_max,
                heartbeat,
            }
            | Self::ConnectionTuneOk {
                channel_max,
                frame_max,
                heartbeat,
            } => {
                w.write_u16(*channel_max);
                w.write_u32(*frame_max);
                w.write_u16(*heartbeat);
            }
            Self::ConnectionOpen {
                virtual_host,
                reserved_1,
                reserved_2,
            } => {
                w.write_short_str(virtual_host);
                w.write_short_str(reserved_1);
                w.write_u8(pack_bits(&[*reserved_2]));
            }
            Self::ConnectionOpenOk { reserved_1 } => {
                w.write_short_str(reserved_1);
            }
            Self::ConnectionClose {
                reply_code,
                reply_text,
                class_id,
                method_id,
            }
            | Self::ChannelClose {
                reply_code,
                reply_text,
                class_id,
                method_id,
            } => {
                w.write_u16(*reply_code);
                w.write_short_str(reply_text);
                w.write_u16(*class_id);
                w.write_u16(*method_id);
            }
            Self::ConnectionBlocked { reason } => w.write_short_str(reason),

            // Channel
            Self::ChannelOpen { reserved_1 } => w.write_short_str(reserved_1),
            Self::ChannelOpenOk { reserved_1 } => w.write_long_str_bytes(reserved_1),
            Self::ChannelFlow { active } | Self::ChannelFlowOk { active } => {
                w.write_u8(pack_bits(&[*active]));
            }

            // Exchange
            Self::ExchangeDeclare {
                reserved_1,
                exchange,
                exchange_type,
                passive,
                durable,
                auto_delete,
                internal,
                nowait,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(exchange);
                w.write_short_str(exchange_type);
                w.write_u8(pack_bits(&[
                    *passive,
                    *durable,
                    *auto_delete,
                    *internal,
                    *nowait,
                ]));
                w.write_field_table(arguments);
            }
            Self::ExchangeDelete {
                reserved_1,
                exchange,
                if_unused,
                nowait,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(exchange);
                w.write_u8(pack_bits(&[*if_unused, *nowait]));
            }
            Self::ExchangeBind {
                reserved_1,
                destination,
                source,
                routing_key,
                nowait,
                arguments,
            }
            | Self::ExchangeUnbind {
                reserved_1,
                destination,
                source,
                routing_key,
                nowait,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(destination);
                w.write_short_str(source);
                w.write_short_str(routing_key);
                w.write_u8(pack_bits(&[*nowait]));
                w.write_field_table(arguments);
            }

            // Queue
            Self::QueueDeclare {
                reserved_1,
                queue,
                passive,
                durable,
                exclusive,
                auto_delete,
                nowait,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_u8(pack_bits(&[
                    *passive,
                    *durable,
                    *exclusive,
                    *auto_delete,
                    *nowait,
                ]));
                w.write_field_table(arguments);
            }
            Self::QueueDeclareOk {
                queue,
                message_count,
                consumer_count,
            } => {
                w.write_short_str(queue);
                w.write_u32(*message_count);
                w.write_u32(*consumer_count);
            }
            Self::QueueBind {
                reserved_1,
                queue,
                exchange,
                routing_key,
                nowait,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
                w.write_u8(pack_bits(&[*nowait]));
                w.write_field_table(arguments);
            }
            Self::QueuePurge {
                reserved_1,
                queue,
                nowait,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_u8(pack_bits(&[*nowait]));
            }
            Self::QueuePurgeOk { message_count } | Self::QueueDeleteOk { message_count } => {
                w.write_u32(*message_count);
            }
            Self::QueueDelete {
                reserved_1,
                queue,
                if_unused,
                if_empty,
                nowait,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_u8(pack_bits(&[*if_unused, *if_empty, *nowait]));
            }
            Self::QueueUnbind {
                reserved_1,
                queue,
                exchange,
                routing_key,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
                w.write_field_table(arguments);
            }

            // Basic
            Self::BasicQos {
                prefetch_size,
                prefetch_count,
                global,
            } => {
                w.write_u32(*prefetch_size);
                w.write_u16(*prefetch_count);
                w.write_u8(pack_bits(&[*global]));
            }
            Self::BasicConsume {
                reserved_1,
                queue,
                consumer_tag,
                no_local,
                no_ack,
                exclusive,
                nowait,
                arguments,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_short_str(consumer_tag);
                w.write_u8(pack_bits(&[*no_local, *no_ack, *exclusive, *nowait]));
                w.write_field_table(arguments);
            }
            Self::BasicConsumeOk { consumer_tag } | Self::BasicCancelOk { consumer_tag } => {
                w.write_short_str(consumer_tag);
            }
            Self::BasicCancel {
                consumer_tag,
                nowait,
            } => {
                w.write_short_str(consumer_tag);
                w.write_u8(pack_bits(&[*nowait]));
            }
            Self::BasicPublish {
                reserved_1,
                exchange,
                routing_key,
                mandatory,
                immediate,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
                w.write_u8(pack_bits(&[*mandatory, *immediate]));
            }
            Self::BasicReturn {
                reply_code,
                reply_text,
                exchange,
                routing_key,
            } => {
                w.write_u16(*reply_code);
                w.write_short_str(reply_text);
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
            }
            Self::BasicDeliver {
                consumer_tag,
                delivery_tag,
                redelivered,
                exchange,
                routing_key,
            } => {
                w.write_short_str(consumer_tag);
                w.write_u64(*delivery_tag);
                w.write_u8(pack_bits(&[*redelivered]));
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
            }
            Self::BasicGet {
                reserved_1,
                queue,
                no_ack,
            } => {
                w.write_u16(*reserved_1);
                w.write_short_str(queue);
                w.write_u8(pack_bits(&[*no_ack]));
            }
            Self::BasicGetOk {
                delivery_tag,
                redelivered,
                exchange,
                routing_key,
                message_count,
            } => {
                w.write_u64(*delivery_tag);
                w.write_u8(pack_bits(&[*redelivered]));
                w.write_short_str(exchange);
                w.write_short_str(routing_key);
                w.write_u32(*message_count);
            }
            Self::BasicGetEmpty { reserved_1 } => w.write_short_str(reserved_1),
            Self::BasicAck {
                delivery_tag,
                multiple,
            } => {
                w.write_u64(*delivery_tag);
                w.write_u8(pack_bits(&[*multiple]));
            }
            Self::BasicReject {
                delivery_tag,
                requeue,
            } => {
                w.write_u64(*delivery_tag);
                w.write_u8(pack_bits(&[*requeue]));
            }
            Self::BasicRecoverAsync { requeue } | Self::BasicRecover { requeue } => {
                w.write_u8(pack_bits(&[*requeue]));
            }
            Self::BasicNack {
                delivery_tag,
                multiple,
                requeue,
            } => {
                w.write_u64(*delivery_tag);
                w.write_u8(pack_bits(&[*multiple, *requeue]));
            }

            // Confirm
            Self::ConfirmSelect { nowait } => w.write_u8(pack_bits(&[*nowait])),

            // Empty payload methods
            Self::ConnectionCloseOk
            | Self::ConnectionUnblocked
            | Self::ChannelCloseOk
            | Self::ExchangeDeclareOk
            | Self::ExchangeDeleteOk
            | Self::ExchangeBindOk
            | Self::ExchangeUnbindOk
            | Self::QueueBindOk
            | Self::QueueUnbindOk
            | Self::BasicQosOk
            | Self::BasicRecoverOk
            | Self::ConfirmSelectOk
            | Self::TxSelect
            | Self::TxSelectOk
            | Self::TxCommit
            | Self::TxCommitOk
            | Self::TxRollback
            | Self::TxRollbackOk => {}
        }

        w.finish()
    }

    pub fn decode(payload: &[u8]) -> RmqResult<Self> {
        let mut r = WireReader::new(payload);
        let class_id = r.read_u16()?;
        let method_id = r.read_u16()?;

        match (class_id, method_id) {
            // Connection
            (CLASS_CONNECTION, 10) => Ok(Self::ConnectionStart {
                version_major: r.read_u8()?,
                version_minor: r.read_u8()?,
                server_properties: r.read_field_table()?,
                mechanisms: r.read_long_str()?,
                locales: r.read_long_str()?,
            }),
            (CLASS_CONNECTION, 11) => Ok(Self::ConnectionStartOk {
                client_properties: r.read_field_table()?,
                mechanism: r.read_short_str()?,
                response: r.read_long_str_bytes()?,
                locale: r.read_short_str()?,
            }),
            (CLASS_CONNECTION, 20) => Ok(Self::ConnectionSecure {
                challenge: r.read_long_str_bytes()?,
            }),
            (CLASS_CONNECTION, 21) => Ok(Self::ConnectionSecureOk {
                response: r.read_long_str_bytes()?,
            }),
            (CLASS_CONNECTION, 30) => Ok(Self::ConnectionTune {
                channel_max: r.read_u16()?,
                frame_max: r.read_u32()?,
                heartbeat: r.read_u16()?,
            }),
            (CLASS_CONNECTION, 31) => Ok(Self::ConnectionTuneOk {
                channel_max: r.read_u16()?,
                frame_max: r.read_u32()?,
                heartbeat: r.read_u16()?,
            }),
            (CLASS_CONNECTION, 40) => {
                let virtual_host = r.read_short_str()?;
                let reserved_1 = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::ConnectionOpen {
                    virtual_host,
                    reserved_1,
                    reserved_2: unpack_bit(bits, 0),
                })
            }
            (CLASS_CONNECTION, 41) => Ok(Self::ConnectionOpenOk {
                reserved_1: r.read_short_str()?,
            }),
            (CLASS_CONNECTION, 50) => Ok(Self::ConnectionClose {
                reply_code: r.read_u16()?,
                reply_text: r.read_short_str()?,
                class_id: r.read_u16()?,
                method_id: r.read_u16()?,
            }),
            (CLASS_CONNECTION, 51) => Ok(Self::ConnectionCloseOk),
            (CLASS_CONNECTION, 60) => Ok(Self::ConnectionBlocked {
                reason: r.read_short_str()?,
            }),
            (CLASS_CONNECTION, 61) => Ok(Self::ConnectionUnblocked),

            // Channel
            (CLASS_CHANNEL, 10) => Ok(Self::ChannelOpen {
                reserved_1: r.read_short_str()?,
            }),
            (CLASS_CHANNEL, 11) => Ok(Self::ChannelOpenOk {
                reserved_1: r.read_long_str_bytes()?,
            }),
            (CLASS_CHANNEL, 20) => Ok(Self::ChannelFlow {
                active: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_CHANNEL, 21) => Ok(Self::ChannelFlowOk {
                active: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_CHANNEL, 40) => Ok(Self::ChannelClose {
                reply_code: r.read_u16()?,
                reply_text: r.read_short_str()?,
                class_id: r.read_u16()?,
                method_id: r.read_u16()?,
            }),
            (CLASS_CHANNEL, 41) => Ok(Self::ChannelCloseOk),

            // Exchange
            (CLASS_EXCHANGE, 10) => {
                let reserved_1 = r.read_u16()?;
                let exchange = r.read_short_str()?;
                let exchange_type = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::ExchangeDeclare {
                    reserved_1,
                    exchange,
                    exchange_type,
                    passive: unpack_bit(bits, 0),
                    durable: unpack_bit(bits, 1),
                    auto_delete: unpack_bit(bits, 2),
                    internal: unpack_bit(bits, 3),
                    nowait: unpack_bit(bits, 4),
                    arguments,
                })
            }
            (CLASS_EXCHANGE, 11) => Ok(Self::ExchangeDeclareOk),
            (CLASS_EXCHANGE, 20) => {
                let reserved_1 = r.read_u16()?;
                let exchange = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::ExchangeDelete {
                    reserved_1,
                    exchange,
                    if_unused: unpack_bit(bits, 0),
                    nowait: unpack_bit(bits, 1),
                })
            }
            (CLASS_EXCHANGE, 21) => Ok(Self::ExchangeDeleteOk),
            (CLASS_EXCHANGE, 30) => {
                let reserved_1 = r.read_u16()?;
                let destination = r.read_short_str()?;
                let source = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::ExchangeBind {
                    reserved_1,
                    destination,
                    source,
                    routing_key,
                    nowait: unpack_bit(bits, 0),
                    arguments,
                })
            }
            (CLASS_EXCHANGE, 31) => Ok(Self::ExchangeBindOk),
            (CLASS_EXCHANGE, 40) => {
                let reserved_1 = r.read_u16()?;
                let destination = r.read_short_str()?;
                let source = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::ExchangeUnbind {
                    reserved_1,
                    destination,
                    source,
                    routing_key,
                    nowait: unpack_bit(bits, 0),
                    arguments,
                })
            }
            (CLASS_EXCHANGE, 51) => Ok(Self::ExchangeUnbindOk),

            // Queue
            (CLASS_QUEUE, 10) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::QueueDeclare {
                    reserved_1,
                    queue,
                    passive: unpack_bit(bits, 0),
                    durable: unpack_bit(bits, 1),
                    exclusive: unpack_bit(bits, 2),
                    auto_delete: unpack_bit(bits, 3),
                    nowait: unpack_bit(bits, 4),
                    arguments,
                })
            }
            (CLASS_QUEUE, 11) => Ok(Self::QueueDeclareOk {
                queue: r.read_short_str()?,
                message_count: r.read_u32()?,
                consumer_count: r.read_u32()?,
            }),
            (CLASS_QUEUE, 20) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let exchange = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::QueueBind {
                    reserved_1,
                    queue,
                    exchange,
                    routing_key,
                    nowait: unpack_bit(bits, 0),
                    arguments,
                })
            }
            (CLASS_QUEUE, 21) => Ok(Self::QueueBindOk),
            (CLASS_QUEUE, 30) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::QueuePurge {
                    reserved_1,
                    queue,
                    nowait: unpack_bit(bits, 0),
                })
            }
            (CLASS_QUEUE, 31) => Ok(Self::QueuePurgeOk {
                message_count: r.read_u32()?,
            }),
            (CLASS_QUEUE, 40) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::QueueDelete {
                    reserved_1,
                    queue,
                    if_unused: unpack_bit(bits, 0),
                    if_empty: unpack_bit(bits, 1),
                    nowait: unpack_bit(bits, 2),
                })
            }
            (CLASS_QUEUE, 41) => Ok(Self::QueueDeleteOk {
                message_count: r.read_u32()?,
            }),
            (CLASS_QUEUE, 50) => Ok(Self::QueueUnbind {
                reserved_1: r.read_u16()?,
                queue: r.read_short_str()?,
                exchange: r.read_short_str()?,
                routing_key: r.read_short_str()?,
                arguments: r.read_field_table()?,
            }),
            (CLASS_QUEUE, 51) => Ok(Self::QueueUnbindOk),

            // Basic
            (CLASS_BASIC, 10) => Ok(Self::BasicQos {
                prefetch_size: r.read_u32()?,
                prefetch_count: r.read_u16()?,
                global: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_BASIC, 11) => Ok(Self::BasicQosOk),
            (CLASS_BASIC, 20) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let consumer_tag = r.read_short_str()?;
                let bits = r.read_u8()?;
                let arguments = r.read_field_table()?;
                Ok(Self::BasicConsume {
                    reserved_1,
                    queue,
                    consumer_tag,
                    no_local: unpack_bit(bits, 0),
                    no_ack: unpack_bit(bits, 1),
                    exclusive: unpack_bit(bits, 2),
                    nowait: unpack_bit(bits, 3),
                    arguments,
                })
            }
            (CLASS_BASIC, 21) => Ok(Self::BasicConsumeOk {
                consumer_tag: r.read_short_str()?,
            }),
            (CLASS_BASIC, 30) => {
                let consumer_tag = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::BasicCancel {
                    consumer_tag,
                    nowait: unpack_bit(bits, 0),
                })
            }
            (CLASS_BASIC, 31) => Ok(Self::BasicCancelOk {
                consumer_tag: r.read_short_str()?,
            }),
            (CLASS_BASIC, 40) => {
                let reserved_1 = r.read_u16()?;
                let exchange = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::BasicPublish {
                    reserved_1,
                    exchange,
                    routing_key,
                    mandatory: unpack_bit(bits, 0),
                    immediate: unpack_bit(bits, 1),
                })
            }
            (CLASS_BASIC, 50) => Ok(Self::BasicReturn {
                reply_code: r.read_u16()?,
                reply_text: r.read_short_str()?,
                exchange: r.read_short_str()?,
                routing_key: r.read_short_str()?,
            }),
            (CLASS_BASIC, 60) => {
                let consumer_tag = r.read_short_str()?;
                let delivery_tag = r.read_u64()?;
                let bits = r.read_u8()?;
                let exchange = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                Ok(Self::BasicDeliver {
                    consumer_tag,
                    delivery_tag,
                    redelivered: unpack_bit(bits, 0),
                    exchange,
                    routing_key,
                })
            }
            (CLASS_BASIC, 70) => {
                let reserved_1 = r.read_u16()?;
                let queue = r.read_short_str()?;
                let bits = r.read_u8()?;
                Ok(Self::BasicGet {
                    reserved_1,
                    queue,
                    no_ack: unpack_bit(bits, 0),
                })
            }
            (CLASS_BASIC, 71) => {
                let delivery_tag = r.read_u64()?;
                let bits = r.read_u8()?;
                let exchange = r.read_short_str()?;
                let routing_key = r.read_short_str()?;
                let message_count = r.read_u32()?;
                Ok(Self::BasicGetOk {
                    delivery_tag,
                    redelivered: unpack_bit(bits, 0),
                    exchange,
                    routing_key,
                    message_count,
                })
            }
            (CLASS_BASIC, 72) => Ok(Self::BasicGetEmpty {
                reserved_1: r.read_short_str()?,
            }),
            (CLASS_BASIC, 80) => Ok(Self::BasicAck {
                delivery_tag: r.read_u64()?,
                multiple: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_BASIC, 90) => Ok(Self::BasicReject {
                delivery_tag: r.read_u64()?,
                requeue: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_BASIC, 100) => Ok(Self::BasicRecoverAsync {
                requeue: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_BASIC, 110) => Ok(Self::BasicRecover {
                requeue: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_BASIC, 111) => Ok(Self::BasicRecoverOk),
            (CLASS_BASIC, 120) => {
                let delivery_tag = r.read_u64()?;
                let bits = r.read_u8()?;
                Ok(Self::BasicNack {
                    delivery_tag,
                    multiple: unpack_bit(bits, 0),
                    requeue: unpack_bit(bits, 1),
                })
            }

            // Confirm
            (CLASS_CONFIRM, 10) => Ok(Self::ConfirmSelect {
                nowait: unpack_bit(r.read_u8()?, 0),
            }),
            (CLASS_CONFIRM, 11) => Ok(Self::ConfirmSelectOk),

            // Tx
            (CLASS_TX, 10) => Ok(Self::TxSelect),
            (CLASS_TX, 11) => Ok(Self::TxSelectOk),
            (CLASS_TX, 20) => Ok(Self::TxCommit),
            (CLASS_TX, 21) => Ok(Self::TxCommitOk),
            (CLASS_TX, 30) => Ok(Self::TxRollback),
            (CLASS_TX, 31) => Ok(Self::TxRollbackOk),

            _ => Err(AmqpError::not_implemented(
                class_id,
                method_id,
                format!("NOT_IMPLEMENTED - unsupported AMQP method ({class_id}.{method_id})"),
            )),
        }
    }
}

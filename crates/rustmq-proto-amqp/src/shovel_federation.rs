use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustmq_common::{Result, RustMqError};
use rustmq_config::{FederationUpstreamConfig, RustMqConfig, ShovelConfig};
use rustmq_core_rmq::{
    BasicProperties, ChannelEvent, ConnectionRegistration, ConsumeOptions, FieldTable, FieldValue,
    PublishRequest, QueueDeclareOptions, RabbitMqBroker, RuntimeParameter,
};
use serde_json::Value as JsonValue;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::codec::{
    BASIC_CLASS_ID, ContentHeader, decode_content_header, encode_content_header,
};
use crate::frame::{
    AMQP_PROTOCOL_HEADER, FRAME_BODY, FRAME_HEADER, FRAME_HEARTBEAT, FRAME_METHOD, FrameReadError,
    MIN_FRAME_MAX, RawFrame, read_frame, split_body_frames, write_frame,
};
use crate::method::AmqpMethod;

const CLIENT_FRAME_MAX: u32 = 131_072;
const CLIENT_HEARTBEAT: u16 = 30;
const LINK_CHANNEL_ID: u16 = 1;

// =========================================================================
// AMQP URI Parser
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmqpEndpoint {
    Local {
        vhost: Option<String>,
    },
    Remote {
        host: String,
        port: u16,
        user: String,
        pass: String,
        vhost: String,
    },
}

/// Strip embedded `user[:pass]@` credentials from an AMQP URI for safe headers, logs, and errors.
pub fn redact_amqp_uri(raw: &str) -> String {
    let trimmed = raw.trim();
    let Some(scheme_end) = trimmed.find("://") else {
        return trimmed.to_owned();
    };
    let scheme = &trimmed[..scheme_end + 3];
    let after_scheme = &trimmed[scheme_end + 3..];
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let tail = &after_scheme[authority_end..];
    match authority.rsplit_once('@') {
        Some((_, hostport)) => format!("{scheme}{hostport}{tail}"),
        None => trimmed.to_owned(),
    }
}

/// Parse an AMQP URI (`local`, `amqp://local[/vhost]`, or `amqp://[user[:pass]@]host[:port][/vhost][?query]`).
pub fn parse_amqp_uri(raw: &str) -> Result<AmqpEndpoint> {
    let trimmed = raw.trim();
    let safe_uri = redact_amqp_uri(trimmed);
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("local") {
        return Ok(AmqpEndpoint::Local { vhost: None });
    }

    let without_query = trimmed.split(['?', '#']).next().unwrap_or(trimmed);
    if without_query.len() < 7 || !without_query[..7].eq_ignore_ascii_case("amqp://") {
        return Err(RustMqError::Config(format!(
            "unsupported AMQP URI '{safe_uri}' (expected 'local' or 'amqp://...')"
        )));
    }
    let rest = &without_query[7..];

    let (authority, path_part) = match rest.find('/') {
        Some(idx) => (&rest[..idx], Some(&rest[idx + 1..])),
        None => (rest, None),
    };

    if authority.eq_ignore_ascii_case("local") {
        let vh = match path_part {
            None => None,
            Some("") => Some("/".into()),
            Some(p) => Some(percent_decode(p)),
        };
        return Ok(AmqpEndpoint::Local { vhost: vh });
    }

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };

    let (user, pass) = match userinfo {
        Some(u) => match u.split_once(':') {
            Some((usr, pwd)) => (percent_decode(usr), percent_decode(pwd)),
            None => (percent_decode(u), String::new()),
        },
        None => ("guest".into(), "guest".into()),
    };

    let (host, port) = if let Some(after_open) = hostport.strip_prefix('[') {
        let close = after_open.find(']').ok_or_else(|| {
            RustMqError::Config(format!("invalid IPv6 host in AMQP URI '{safe_uri}'"))
        })?;
        let h = &after_open[..close];
        let tail = &after_open[close + 1..];
        let p = if let Some(port_str) = tail.strip_prefix(':') {
            port_str.parse::<u16>().map_err(|e| {
                RustMqError::Config(format!("invalid port in AMQP URI '{safe_uri}': {e}"))
            })?
        } else {
            5672
        };
        (h.to_owned(), p)
    } else if let Some((h, port_str)) = hostport.rsplit_once(':') {
        let p = port_str.parse::<u16>().map_err(|e| {
            RustMqError::Config(format!("invalid port in AMQP URI '{safe_uri}': {e}"))
        })?;
        (h.to_owned(), p)
    } else {
        (hostport.to_owned(), 5672)
    };

    if host.is_empty() {
        return Err(RustMqError::Config(format!(
            "empty host in AMQP URI '{safe_uri}'"
        )));
    }

    let vhost = match path_part {
        None | Some("") => "/".into(),
        Some(p) => percent_decode(p),
    };

    Ok(AmqpEndpoint::Remote {
        host,
        port,
        user,
        pass,
        vhost,
    })
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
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

// =========================================================================
// Native Async AMQP 0-9-1 Client (for Remote Shovel & Federation Links)
// =========================================================================

struct RemoteDelivery {
    delivery_tag: u64,
    redelivered: bool,
    exchange: String,
    routing_key: String,
    properties: BasicProperties,
    body: Bytes,
}

struct AmqpClient {
    stream: BufWriter<TcpStream>,
    frame_max: u32,
}

impl AmqpClient {
    async fn connect(host: &str, port: u16, user: &str, pass: &str, vhost: &str) -> Result<Self> {
        let tcp = TcpStream::connect((host, port)).await?;
        let _ = tcp.set_nodelay(true);
        let mut stream = BufWriter::with_capacity(64 * 1024, tcp);

        stream.write_all(&AMQP_PROTOCOL_HEADER).await?;
        stream.flush().await?;

        let start = Self::read_method_frame(&mut stream, CLIENT_FRAME_MAX, 0).await?;
        if !matches!(start, AmqpMethod::ConnectionStart { .. }) {
            return Err(RustMqError::Protocol(format!(
                "expected Connection.Start, got {start:?}"
            )));
        }

        let mut client_props = FieldTable::new();
        client_props.insert(
            "product".into(),
            FieldValue::LongString("RustMQ-LinkClient".into()),
        );
        let start_ok = AmqpMethod::ConnectionStartOk {
            client_properties: client_props,
            mechanism: "PLAIN".into(),
            response: format!("\0{user}\0{pass}").into_bytes(),
            locale: "en_US".into(),
        };
        Self::send_method(&mut stream, 0, &start_ok).await?;

        let tune = Self::read_method_frame(&mut stream, CLIENT_FRAME_MAX, 0).await?;
        let (server_ch_max, server_frame_max, server_hb) = match tune {
            AmqpMethod::ConnectionTune {
                channel_max,
                frame_max,
                heartbeat,
            } => (channel_max, frame_max, heartbeat),
            other => {
                return Err(RustMqError::Protocol(format!(
                    "expected Connection.Tune, got {other:?}"
                )));
            }
        };

        let negotiated_frame_max = if server_frame_max == 0 {
            CLIENT_FRAME_MAX
        } else {
            server_frame_max.clamp(MIN_FRAME_MAX, CLIENT_FRAME_MAX)
        };
        let negotiated_ch_max = if server_ch_max == 0 {
            2047
        } else {
            server_ch_max.min(2047)
        };
        let negotiated_hb = if server_hb == 0 {
            0
        } else {
            server_hb.min(CLIENT_HEARTBEAT)
        };

        Self::send_method(
            &mut stream,
            0,
            &AmqpMethod::ConnectionTuneOk {
                channel_max: negotiated_ch_max,
                frame_max: negotiated_frame_max,
                heartbeat: negotiated_hb,
            },
        )
        .await?;

        Self::send_method(
            &mut stream,
            0,
            &AmqpMethod::ConnectionOpen {
                virtual_host: vhost.to_owned(),
                reserved_1: String::new(),
                reserved_2: false,
            },
        )
        .await?;

        let open_ok = Self::read_method_frame(&mut stream, negotiated_frame_max, 0).await?;
        if !matches!(open_ok, AmqpMethod::ConnectionOpenOk { .. }) {
            return Err(RustMqError::Protocol(format!(
                "expected Connection.OpenOk, got {open_ok:?}"
            )));
        }

        Self::send_method(
            &mut stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::ChannelOpen {
                reserved_1: String::new(),
            },
        )
        .await?;
        let ch_ok =
            Self::read_method_frame(&mut stream, negotiated_frame_max, LINK_CHANNEL_ID).await?;
        if !matches!(ch_ok, AmqpMethod::ChannelOpenOk { .. }) {
            return Err(RustMqError::Protocol(format!(
                "expected Channel.OpenOk, got {ch_ok:?}"
            )));
        }

        Ok(Self {
            stream,
            frame_max: negotiated_frame_max,
        })
    }

    async fn declare_queue(
        &mut self,
        queue: &str,
        passive: bool,
        durable: bool,
        exclusive: bool,
        auto_delete: bool,
    ) -> Result<String> {
        Self::send_method(
            &mut self.stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::QueueDeclare {
                reserved_1: 0,
                queue: queue.to_owned(),
                passive,
                durable,
                exclusive,
                auto_delete,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await?;
        let ok = Self::read_method_frame(&mut self.stream, self.frame_max, LINK_CHANNEL_ID).await?;
        match ok {
            AmqpMethod::QueueDeclareOk { queue, .. } => Ok(queue),
            other => Err(RustMqError::Protocol(format!(
                "expected Queue.DeclareOk, got {other:?}"
            ))),
        }
    }

    async fn bind_queue(
        &mut self,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        nowait: bool,
    ) -> Result<()> {
        Self::send_method(
            &mut self.stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::QueueBind {
                reserved_1: 0,
                queue: queue.to_owned(),
                exchange: exchange.to_owned(),
                routing_key: routing_key.to_owned(),
                nowait,
                arguments: FieldTable::new(),
            },
        )
        .await?;
        if !nowait {
            let ok =
                Self::read_method_frame(&mut self.stream, self.frame_max, LINK_CHANNEL_ID).await?;
            if !matches!(ok, AmqpMethod::QueueBindOk) {
                return Err(RustMqError::Protocol(format!(
                    "expected Queue.BindOk, got {ok:?}"
                )));
            }
        }
        Ok(())
    }

    async fn basic_qos(&mut self, prefetch_count: u16) -> Result<()> {
        Self::send_method(
            &mut self.stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::BasicQos {
                prefetch_size: 0,
                prefetch_count,
                global: false,
            },
        )
        .await?;
        let ok = Self::read_method_frame(&mut self.stream, self.frame_max, LINK_CHANNEL_ID).await?;
        if !matches!(ok, AmqpMethod::BasicQosOk) {
            return Err(RustMqError::Protocol(format!(
                "expected Basic.QosOk, got {ok:?}"
            )));
        }
        Ok(())
    }

    async fn basic_consume(&mut self, queue: &str, no_ack: bool) -> Result<String> {
        Self::send_method(
            &mut self.stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::BasicConsume {
                reserved_1: 0,
                queue: queue.to_owned(),
                consumer_tag: String::new(),
                no_local: false,
                no_ack,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::new(),
            },
        )
        .await?;
        let ok = Self::read_method_frame(&mut self.stream, self.frame_max, LINK_CHANNEL_ID).await?;
        match ok {
            AmqpMethod::BasicConsumeOk { consumer_tag } => Ok(consumer_tag),
            other => Err(RustMqError::Protocol(format!(
                "expected Basic.ConsumeOk, got {other:?}"
            ))),
        }
    }

    async fn basic_publish(
        &mut self,
        exchange: &str,
        routing_key: &str,
        properties: &BasicProperties,
        body: &Bytes,
    ) -> Result<()> {
        let method = AmqpMethod::BasicPublish {
            reserved_1: 0,
            exchange: exchange.to_owned(),
            routing_key: routing_key.to_owned(),
            mandatory: false,
            immediate: false,
        };
        write_frame(
            &mut self.stream,
            &RawFrame::method(LINK_CHANNEL_ID, method.encode()),
        )
        .await?;
        let hdr = encode_content_header(&ContentHeader {
            class_id: BASIC_CLASS_ID,
            weight: 0,
            body_size: body.len() as u64,
            properties: properties.clone(),
        });
        write_frame(&mut self.stream, &RawFrame::header(LINK_CHANNEL_ID, hdr)).await?;
        for bf in split_body_frames(LINK_CHANNEL_ID, body, self.frame_max) {
            write_frame(&mut self.stream, &bf).await?;
        }
        self.stream.flush().await?;
        Ok(())
    }

    async fn basic_ack(&mut self, delivery_tag: u64) -> Result<()> {
        Self::send_method(
            &mut self.stream,
            LINK_CHANNEL_ID,
            &AmqpMethod::BasicAck {
                delivery_tag,
                multiple: false,
            },
        )
        .await
    }

    async fn next_delivery(&mut self) -> Result<Option<RemoteDelivery>> {
        loop {
            let frame = match read_frame(&mut self.stream, self.frame_max).await {
                Ok(f) => f,
                Err(FrameReadError::Eof) => return Ok(None),
                Err(FrameReadError::Io(e)) => return Err(RustMqError::Io(e)),
                Err(FrameReadError::Protocol(e)) => return Err(e.into_rustmq_error()),
            };

            if frame.frame_type == FRAME_HEARTBEAT {
                let _ = write_frame(&mut self.stream, &RawFrame::heartbeat()).await;
                let _ = self.stream.flush().await;
                continue;
            }
            if frame.frame_type != FRAME_METHOD {
                continue;
            }

            let method = AmqpMethod::decode(&frame.payload).map_err(|e| e.into_rustmq_error())?;
            match method {
                AmqpMethod::BasicDeliver {
                    delivery_tag,
                    redelivered,
                    exchange,
                    routing_key,
                    ..
                } => {
                    let hdr_frame = self.read_non_heartbeat_frame().await?;
                    if hdr_frame.frame_type != FRAME_HEADER {
                        return Err(RustMqError::Protocol(
                            "expected content header after Basic.Deliver".into(),
                        ));
                    }
                    let header = decode_content_header(&hdr_frame.payload)
                        .map_err(|e| e.into_rustmq_error())?;
                    let mut body = BytesMut::with_capacity(header.body_size as usize);
                    while (body.len() as u64) < header.body_size {
                        let bf = self.read_non_heartbeat_frame().await?;
                        if bf.frame_type != FRAME_BODY {
                            return Err(RustMqError::Protocol(
                                "expected content body frame".into(),
                            ));
                        }
                        body.extend_from_slice(&bf.payload);
                    }
                    return Ok(Some(RemoteDelivery {
                        delivery_tag,
                        redelivered,
                        exchange,
                        routing_key,
                        properties: header.properties,
                        body: body.freeze(),
                    }));
                }
                AmqpMethod::ConnectionClose { reply_text, .. } => {
                    let _ = Self::send_method(&mut self.stream, 0, &AmqpMethod::ConnectionCloseOk)
                        .await;
                    return Err(RustMqError::Protocol(format!(
                        "remote broker closed connection: {reply_text}"
                    )));
                }
                AmqpMethod::ChannelClose { reply_text, .. } => {
                    let _ = Self::send_method(
                        &mut self.stream,
                        frame.channel,
                        &AmqpMethod::ChannelCloseOk,
                    )
                    .await;
                    return Err(RustMqError::Protocol(format!(
                        "remote broker closed channel: {reply_text}"
                    )));
                }
                _ => {}
            }
        }
    }

    async fn read_non_heartbeat_frame(&mut self) -> Result<RawFrame> {
        loop {
            let frame = match read_frame(&mut self.stream, self.frame_max).await {
                Ok(f) => f,
                Err(FrameReadError::Eof) => {
                    return Err(RustMqError::Protocol("unexpected EOF reading AMQP frame".into()));
                }
                Err(FrameReadError::Io(e)) => return Err(RustMqError::Io(e)),
                Err(FrameReadError::Protocol(e)) => return Err(e.into_rustmq_error()),
            };
            if frame.frame_type == FRAME_HEARTBEAT {
                let _ = write_frame(&mut self.stream, &RawFrame::heartbeat()).await;
                let _ = self.stream.flush().await;
                continue;
            }
            return Ok(frame);
        }
    }

    async fn send_method(
        stream: &mut BufWriter<TcpStream>,
        channel: u16,
        method: &AmqpMethod,
    ) -> Result<()> {
        write_frame(stream, &RawFrame::method(channel, method.encode())).await?;
        stream.flush().await?;
        Ok(())
    }

    async fn read_method_frame(
        stream: &mut BufWriter<TcpStream>,
        frame_max: u32,
        expected_channel: u16,
    ) -> Result<AmqpMethod> {
        loop {
            let frame = match read_frame(stream, frame_max).await {
                Ok(f) => f,
                Err(FrameReadError::Eof) => {
                    return Err(RustMqError::Protocol("remote AMQP broker closed socket".into()));
                }
                Err(FrameReadError::Io(e)) => return Err(RustMqError::Io(e)),
                Err(FrameReadError::Protocol(e)) => return Err(e.into_rustmq_error()),
            };
            if frame.frame_type == FRAME_HEARTBEAT {
                let _ = write_frame(stream, &RawFrame::heartbeat()).await;
                let _ = stream.flush().await;
                continue;
            }
            if frame.frame_type != FRAME_METHOD {
                continue;
            }
            let method = AmqpMethod::decode(&frame.payload).map_err(|e| e.into_rustmq_error())?;
            if let AmqpMethod::ConnectionClose {
                reply_code,
                reply_text,
                ..
            } = method
            {
                let _ = Self::send_method(stream, 0, &AmqpMethod::ConnectionCloseOk).await;
                return Err(RustMqError::Protocol(format!(
                    "AMQP Connection.Close {reply_code}: {reply_text}"
                )));
            }
            if let AmqpMethod::ChannelClose {
                reply_code,
                reply_text,
                ..
            } = method
            {
                let _ = Self::send_method(stream, frame.channel, &AmqpMethod::ChannelCloseOk).await;
                return Err(RustMqError::Protocol(format!(
                    "AMQP Channel.Close {reply_code}: {reply_text}"
                )));
            }
            if frame.channel == expected_channel {
                return Ok(method);
            }
        }
    }
}

// =========================================================================
// Shovel Engine (Static Config + Dynamic "shovel" Runtime Parameters)
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct ShovelSpec {
    name: String,
    vhost: String,
    src_uri: String,
    src_queue: String,
    dest_uri: String,
    dest_exchange: String,
    dest_routing_key: String,
    dest_queue: String,
}

impl ShovelSpec {
    fn from_config(c: &ShovelConfig) -> Self {
        Self {
            name: c.name.clone(),
            vhost: c.vhost.clone(),
            src_uri: c.src_uri.clone(),
            src_queue: c.src_queue.clone(),
            dest_uri: c.dest_uri.clone(),
            dest_exchange: c.dest_exchange.clone(),
            dest_routing_key: c.dest_routing_key.clone(),
            dest_queue: c.dest_queue.clone(),
        }
    }

    fn from_parameter(p: &RuntimeParameter) -> Option<Self> {
        let obj = p.value.as_object()?;
        let src_uri = json_uri(obj, &["src-uri", "src_uri"])?;
        let src_queue = json_str(obj, &["src-queue", "src_queue"])?;
        if src_queue.is_empty() {
            return None;
        }
        let dest_uri = json_uri(obj, &["dest-uri", "dest_uri"]).unwrap_or_else(|| "local".into());
        let dest_exchange =
            json_str(obj, &["dest-exchange", "dest_exchange"]).unwrap_or_default();
        let dest_routing_key = json_str(
            obj,
            &["dest-routing-key", "dest_routing_key", "dest-exchange-key"],
        )
        .unwrap_or_default();
        let dest_queue = json_str(obj, &["dest-queue", "dest_queue"]).unwrap_or_default();

        Some(Self {
            name: p.name.clone(),
            vhost: p.vhost.clone(),
            src_uri,
            src_queue,
            dest_uri,
            dest_exchange,
            dest_routing_key,
            dest_queue,
        })
    }

    fn effective_dest(&self, orig_routing_key: &str) -> (String, String) {
        if !self.dest_exchange.is_empty() {
            let rk = if self.dest_routing_key.is_empty() {
                orig_routing_key.to_owned()
            } else {
                self.dest_routing_key.clone()
            };
            (self.dest_exchange.clone(), rk)
        } else if !self.dest_queue.is_empty() {
            (String::new(), self.dest_queue.clone())
        } else {
            let rk = if self.dest_routing_key.is_empty() {
                orig_routing_key.to_owned()
            } else {
                self.dest_routing_key.clone()
            };
            (String::new(), rk)
        }
    }
}

/// Manages static and dynamic RabbitMQ Shovel links.
pub struct ShovelManager {
    handle: JoinHandle<()>,
}

impl ShovelManager {
    pub fn start(
        static_shovels: Vec<ShovelConfig>,
        broker: Arc<RabbitMqBroker>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let handle = tokio::spawn(async move {
            run_shovel_manager(static_shovels, broker, shutdown).await;
        });
        Self { handle }
    }

    pub async fn join(self) {
        let _ = self.handle.await;
    }
}

struct ActiveWorker<S> {
    spec: S,
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

async fn run_shovel_manager(
    static_shovels: Vec<ShovelConfig>,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut params_rx = broker.subscribe_parameters_changed();
    let mut workers: HashMap<(String, String), ActiveWorker<ShovelSpec>> = HashMap::new();

    reconcile_shovels(&static_shovels, &broker, &mut workers);

    loop {
        tokio::select! {
            res = params_rx.changed() => {
                if res.is_err() {
                    break;
                }
                reconcile_shovels(&static_shovels, &broker, &mut workers);
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    for (_, w) in workers.drain() {
        let _ = w.stop_tx.send_replace(true);
        let _ = w.handle.await;
    }
}

fn reconcile_shovels(
    static_shovels: &[ShovelConfig],
    broker: &Arc<RabbitMqBroker>,
    workers: &mut HashMap<(String, String), ActiveWorker<ShovelSpec>>,
) {
    let mut desired: BTreeMap<(String, String), ShovelSpec> = BTreeMap::new();
    for c in static_shovels {
        let spec = ShovelSpec::from_config(c);
        desired.insert((spec.vhost.clone(), spec.name.clone()), spec);
    }
    for p in broker.list_parameters(Some("shovel"), None) {
        if let Some(spec) = ShovelSpec::from_parameter(&p) {
            desired.insert((spec.vhost.clone(), spec.name.clone()), spec);
        }
    }

    // Stop removed or modified workers.
    let existing_keys: Vec<(String, String)> = workers.keys().cloned().collect();
    for key in existing_keys {
        let needs_stop = match desired.get(&key) {
            None => true,
            Some(new_spec) => workers.get(&key).is_some_and(|w| &w.spec != new_spec),
        };
        if needs_stop && let Some(w) = workers.remove(&key) {
            let _ = w.stop_tx.send_replace(true);
            w.handle.abort();
        }
    }

    // Start newly added or updated workers.
    for (key, spec) in desired {
        if workers.contains_key(&key) {
            continue;
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        let b = Arc::clone(broker);
        let s = spec.clone();
        let handle = tokio::spawn(async move {
            run_shovel_worker(s, b, stop_rx).await;
        });
        workers.insert(
            key,
            ActiveWorker {
                spec,
                stop_tx,
                handle,
            },
        );
    }
}

async fn run_shovel_worker(
    spec: ShovelSpec,
    broker: Arc<RabbitMqBroker>,
    mut stop: watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_millis(50);
    loop {
        if *stop.borrow() {
            break;
        }
        let res = match (parse_amqp_uri(&spec.src_uri), parse_amqp_uri(&spec.dest_uri)) {
            (Ok(src), Ok(dest)) => {
                run_shovel_session(&spec, src, dest, &broker, &mut stop).await
            }
            (Err(e), _) | (_, Err(e)) => Err(e),
        };

        if *stop.borrow() {
            break;
        }
        match res {
            Ok(()) => {
                backoff = Duration::from_millis(50);
            }
            Err(e) => {
                debug!(shovel = %spec.name, error = %e, "shovel session ended; retrying");
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = stop.changed() => {
                if *stop.borrow() {
                    break;
                }
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

async fn run_shovel_session(
    spec: &ShovelSpec,
    src: AmqpEndpoint,
    dest: AmqpEndpoint,
    broker: &Arc<RabbitMqBroker>,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let local_user = broker.config().default_user.clone();

    match (src, dest) {
        (AmqpEndpoint::Local { vhost: src_vh }, AmqpEndpoint::Local { vhost: dest_vh }) => {
            let sv = src_vh.unwrap_or_else(|| spec.vhost.clone());
            let dv = dest_vh.unwrap_or_else(|| spec.vhost.clone());
            let (conn_id, mut rx) = subscribe_local_queue(broker, &sv, &local_user, &spec.src_queue)?;
            let _guard = LocalConnGuard {
                broker: Arc::clone(broker),
                conn_id,
            };
            info!(shovel = %spec.name, src_queue = %spec.src_queue, "local->local shovel active");
            loop {
                tokio::select! {
                    maybe_ev = rx.recv() => {
                        let Some((_, ev)) = maybe_ev else { break };
                        match ev {
                            ChannelEvent::Deliver(msg) => {
                                let (ex, rk) = spec.effective_dest(&msg.routing_key);
                                broker
                                    .management_publish(
                                        &local_user,
                                        &dv,
                                        PublishRequest {
                                            exchange: ex,
                                            routing_key: rk,
                                            mandatory: false,
                                            immediate: false,
                                            properties: msg.properties,
                                            body: msg.body,
                                        },
                                    )
                                    .await
                                    .map_err(|e| e.into_rustmq_error())?;
                                broker
                                    .basic_ack(conn_id, LINK_CHANNEL_ID, msg.delivery_tag, false)
                                    .map_err(|e| e.into_rustmq_error())?;
                            }
                            ChannelEvent::ConsumerCancelled { .. } => break,
                            _ => {}
                        }
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
        (
            AmqpEndpoint::Remote {
                host,
                port,
                user,
                pass,
                vhost,
            },
            AmqpEndpoint::Local { vhost: dest_vh },
        ) => {
            let dv = dest_vh.unwrap_or_else(|| spec.vhost.clone());
            let mut client = AmqpClient::connect(&host, port, &user, &pass, &vhost).await?;
            client.basic_qos(64).await?;
            let _ = client.basic_consume(&spec.src_queue, false).await?;
            info!(shovel = %spec.name, src = %redact_amqp_uri(&spec.src_uri), "remote->local shovel active");
            loop {
                tokio::select! {
                    res = client.next_delivery() => {
                        let Some(msg) = res? else { break };
                        let (ex, rk) = spec.effective_dest(&msg.routing_key);
                        broker
                            .management_publish(
                                &local_user,
                                &dv,
                                PublishRequest {
                                    exchange: ex,
                                    routing_key: rk,
                                    mandatory: false,
                                    immediate: false,
                                    properties: msg.properties,
                                    body: msg.body,
                                },
                            )
                            .await
                            .map_err(|e| e.into_rustmq_error())?;
                        client.basic_ack(msg.delivery_tag).await?;
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
        (
            AmqpEndpoint::Local { vhost: src_vh },
            AmqpEndpoint::Remote {
                host,
                port,
                user,
                pass,
                vhost,
            },
        ) => {
            let sv = src_vh.unwrap_or_else(|| spec.vhost.clone());
            let mut dest_client = AmqpClient::connect(&host, port, &user, &pass, &vhost).await?;
            let (conn_id, mut rx) = subscribe_local_queue(broker, &sv, &local_user, &spec.src_queue)?;
            let _guard = LocalConnGuard {
                broker: Arc::clone(broker),
                conn_id,
            };
            info!(shovel = %spec.name, dest = %redact_amqp_uri(&spec.dest_uri), "local->remote shovel active");
            loop {
                tokio::select! {
                    maybe_ev = rx.recv() => {
                        let Some((_, ev)) = maybe_ev else { break };
                        match ev {
                            ChannelEvent::Deliver(msg) => {
                                let (ex, rk) = spec.effective_dest(&msg.routing_key);
                                dest_client
                                    .basic_publish(&ex, &rk, &msg.properties, &msg.body)
                                    .await?;
                                broker
                                    .basic_ack(conn_id, LINK_CHANNEL_ID, msg.delivery_tag, false)
                                    .map_err(|e| e.into_rustmq_error())?;
                            }
                            ChannelEvent::ConsumerCancelled { .. } => break,
                            _ => {}
                        }
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
        (
            AmqpEndpoint::Remote {
                host: sh,
                port: sp,
                user: su,
                pass: spw,
                vhost: svh,
            },
            AmqpEndpoint::Remote {
                host: dh,
                port: dp,
                user: du,
                pass: dpw,
                vhost: dvh,
            },
        ) => {
            let mut src_client = AmqpClient::connect(&sh, sp, &su, &spw, &svh).await?;
            let mut dest_client = AmqpClient::connect(&dh, dp, &du, &dpw, &dvh).await?;
            src_client.basic_qos(64).await?;
            let _ = src_client.basic_consume(&spec.src_queue, false).await?;
            info!(shovel = %spec.name, "remote->remote shovel active");
            loop {
                tokio::select! {
                    res = src_client.next_delivery() => {
                        let Some(msg) = res? else { break };
                        let (ex, rk) = spec.effective_dest(&msg.routing_key);
                        dest_client
                            .basic_publish(&ex, &rk, &msg.properties, &msg.body)
                            .await?;
                        src_client.basic_ack(msg.delivery_tag).await?;
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

// =========================================================================
// Federation Engine (Static Config + Dynamic "federation-upstream" Parameters)
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct FederationSpec {
    name: String,
    vhost: String,
    uri: String,
    exchange: String,
    queue: String,
    max_hops: u32,
}

impl FederationSpec {
    fn from_config(c: &FederationUpstreamConfig) -> Self {
        Self {
            name: c.name.clone(),
            vhost: c.vhost.clone(),
            uri: c.uri.clone(),
            exchange: c.exchange.clone(),
            queue: c.queue.clone(),
            max_hops: c.max_hops.max(1),
        }
    }

    fn from_parameter(p: &RuntimeParameter) -> Option<Self> {
        let obj = p.value.as_object()?;
        let uri = json_uri(obj, &["uri"])?;
        let exchange = json_str(obj, &["exchange"]).unwrap_or_default();
        let queue = json_str(obj, &["queue"]).unwrap_or_default();
        if exchange.is_empty() && queue.is_empty() {
            return None;
        }
        let max_hops = obj
            .get("max-hops")
            .or_else(|| obj.get("max_hops"))
            .and_then(JsonValue::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(1)
            .max(1);
        Some(Self {
            name: p.name.clone(),
            vhost: p.vhost.clone(),
            uri,
            exchange,
            queue,
            max_hops,
        })
    }
}

/// Manages static and dynamic RabbitMQ Federation upstream links.
pub struct FederationManager {
    handle: JoinHandle<()>,
}

impl FederationManager {
    pub fn start(
        static_upstreams: Vec<FederationUpstreamConfig>,
        broker: Arc<RabbitMqBroker>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let handle = tokio::spawn(async move {
            run_federation_manager(static_upstreams, broker, shutdown).await;
        });
        Self { handle }
    }

    pub async fn join(self) {
        let _ = self.handle.await;
    }
}

async fn run_federation_manager(
    static_upstreams: Vec<FederationUpstreamConfig>,
    broker: Arc<RabbitMqBroker>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut params_rx = broker.subscribe_parameters_changed();
    let mut workers: HashMap<(String, String), ActiveWorker<FederationSpec>> = HashMap::new();

    reconcile_federation(&static_upstreams, &broker, &mut workers);

    loop {
        tokio::select! {
            res = params_rx.changed() => {
                if res.is_err() {
                    break;
                }
                reconcile_federation(&static_upstreams, &broker, &mut workers);
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    for (_, w) in workers.drain() {
        let _ = w.stop_tx.send_replace(true);
        let _ = w.handle.await;
    }
}

fn reconcile_federation(
    static_upstreams: &[FederationUpstreamConfig],
    broker: &Arc<RabbitMqBroker>,
    workers: &mut HashMap<(String, String), ActiveWorker<FederationSpec>>,
) {
    let mut desired: BTreeMap<(String, String), FederationSpec> = BTreeMap::new();
    for c in static_upstreams {
        let spec = FederationSpec::from_config(c);
        desired.insert((spec.vhost.clone(), spec.name.clone()), spec);
    }
    for p in broker.list_parameters(Some("federation-upstream"), None) {
        if let Some(spec) = FederationSpec::from_parameter(&p) {
            desired.insert((spec.vhost.clone(), spec.name.clone()), spec);
        }
    }

    let existing_keys: Vec<(String, String)> = workers.keys().cloned().collect();
    for key in existing_keys {
        let needs_stop = match desired.get(&key) {
            None => true,
            Some(new_spec) => workers.get(&key).is_some_and(|w| &w.spec != new_spec),
        };
        if needs_stop && let Some(w) = workers.remove(&key) {
            let _ = w.stop_tx.send_replace(true);
            w.handle.abort();
        }
    }

    for (key, spec) in desired {
        if workers.contains_key(&key) {
            continue;
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        let b = Arc::clone(broker);
        let s = spec.clone();
        let handle = tokio::spawn(async move {
            run_federation_worker(s, b, stop_rx).await;
        });
        workers.insert(
            key,
            ActiveWorker {
                spec,
                stop_tx,
                handle,
            },
        );
    }
}

async fn run_federation_worker(
    spec: FederationSpec,
    broker: Arc<RabbitMqBroker>,
    mut stop: watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_millis(50);
    loop {
        if *stop.borrow() {
            break;
        }
        let res = match parse_amqp_uri(&spec.uri) {
            Ok(ep) => run_federation_session(&spec, ep, &broker, &mut stop).await,
            Err(e) => Err(e),
        };

        if *stop.borrow() {
            break;
        }
        match res {
            Ok(()) => backoff = Duration::from_millis(50),
            Err(e) => {
                debug!(federation = %spec.name, error = %e, "federation link ended; retrying");
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = stop.changed() => {
                if *stop.borrow() {
                    break;
                }
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

async fn run_federation_session(
    spec: &FederationSpec,
    upstream: AmqpEndpoint,
    broker: &Arc<RabbitMqBroker>,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let local_user = broker.config().default_user.clone();
    let local_cluster = broker.cluster_name();

    match upstream {
        AmqpEndpoint::Remote {
            host,
            port,
            user,
            pass,
            vhost: up_vhost,
        } => {
            let mut client = AmqpClient::connect(&host, port, &user, &pass, &up_vhost).await?;
            client.basic_qos(64).await?;

            let mut bound_rks: HashSet<String> = HashSet::new();
            let upstream_queue = if !spec.exchange.is_empty() {
                let qname = format!(
                    "federation: {} -> {}.{}",
                    local_cluster,
                    spec.exchange,
                    Uuid::new_v4().simple()
                );
                let declared = client
                    .declare_queue(&qname, false, false, true, true)
                    .await?;
                // Bind "#" (captures topic & fanout) plus all current local exchange routing keys (direct).
                client.bind_queue(&declared, &spec.exchange, "#", false).await?;
                bound_rks.insert("#".into());
                for b in broker.list_exchange_source_bindings(&spec.vhost, &spec.exchange) {
                    if bound_rks.insert(b.routing_key.clone()) {
                        client
                            .bind_queue(&declared, &spec.exchange, &b.routing_key, false)
                            .await?;
                    }
                }
                declared
            } else {
                spec.queue.clone()
            };

            let _ = client.basic_consume(&upstream_queue, false).await?;
            info!(
                federation = %spec.name,
                uri = %redact_amqp_uri(&spec.uri),
                exchange = %spec.exchange,
                queue = %spec.queue,
                "remote federation link active"
            );

            let mut sync_tick = tokio::time::interval(Duration::from_millis(100));
            sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    res = client.next_delivery() => {
                        let Some(msg) = res? else { break };
                        forward_federated_message(
                            broker,
                            spec,
                            &local_user,
                            &local_cluster,
                            msg.exchange,
                            msg.routing_key,
                            msg.redelivered,
                            msg.properties,
                            msg.body,
                        )
                        .await?;
                        client.basic_ack(msg.delivery_tag).await?;
                    }
                    _ = sync_tick.tick(), if !spec.exchange.is_empty() => {
                        for b in broker.list_exchange_source_bindings(&spec.vhost, &spec.exchange) {
                            if bound_rks.insert(b.routing_key.clone()) {
                                client
                                    .bind_queue(&upstream_queue, &spec.exchange, &b.routing_key, true)
                                    .await?;
                            }
                        }
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
        AmqpEndpoint::Local { vhost: up_vh } => {
            let uv = up_vh.unwrap_or_else(|| spec.vhost.clone());
            let (conn_id, mut rx) = if !spec.exchange.is_empty() {
                subscribe_local_exchange_federation(
                    broker,
                    &uv,
                    &spec.vhost,
                    &local_user,
                    &spec.exchange,
                    &local_cluster,
                )?
            } else {
                subscribe_local_queue(broker, &uv, &local_user, &spec.queue)?
            };
            let _guard = LocalConnGuard {
                broker: Arc::clone(broker),
                conn_id,
            };
            info!(federation = %spec.name, "local federation link active");
            loop {
                tokio::select! {
                    maybe_ev = rx.recv() => {
                        let Some((_, ev)) = maybe_ev else { break };
                        match ev {
                            ChannelEvent::Deliver(msg) => {
                                forward_federated_message(
                                    broker,
                                    spec,
                                    &local_user,
                                    &local_cluster,
                                    msg.exchange,
                                    msg.routing_key,
                                    msg.redelivered,
                                    msg.properties,
                                    msg.body,
                                )
                                .await?;
                                broker
                                    .basic_ack(conn_id, LINK_CHANNEL_ID, msg.delivery_tag, false)
                                    .map_err(|e| e.into_rustmq_error())?;
                            }
                            ChannelEvent::ConsumerCancelled { .. } => break,
                            _ => {}
                        }
                    }
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn forward_federated_message(
    broker: &Arc<RabbitMqBroker>,
    spec: &FederationSpec,
    local_user: &str,
    local_cluster: &str,
    src_exchange: String,
    routing_key: String,
    redelivered: bool,
    mut properties: BasicProperties,
    body: Bytes,
) -> Result<()> {
    let target_exchange = if !spec.exchange.is_empty() {
        spec.exchange.clone()
    } else {
        String::new()
    };
    let target_routing_key = if !spec.exchange.is_empty() {
        routing_key
    } else {
        spec.queue.clone()
    };

    if !stamp_and_check_federation_headers(
        &mut properties,
        &spec.uri,
        if src_exchange.is_empty() {
            &target_exchange
        } else {
            &src_exchange
        },
        local_cluster,
        redelivered,
        spec.max_hops,
    ) {
        debug!(
            federation = %spec.name,
            max_hops = spec.max_hops,
            "dropping federated message to prevent loop / max_hops exceeded"
        );
        return Ok(());
    }

    if let Err(e) = broker
        .management_publish(
            local_user,
            &spec.vhost,
            PublishRequest {
                exchange: target_exchange,
                routing_key: target_routing_key,
                mandatory: false,
                immediate: false,
                properties,
                body,
            },
        )
        .await
    {
        warn!(federation = %spec.name, error = %e, "failed to republish federated message locally");
    }
    Ok(())
}

/// Checks `x-received-from` against `max_hops` and cluster cycle prevention, then stamps the
/// current hop entry. Returns `true` if the message should be forwarded, `false` if dropped.
pub fn stamp_and_check_federation_headers(
    properties: &mut BasicProperties,
    upstream_uri: &str,
    exchange: &str,
    local_cluster: &str,
    redelivered: bool,
    max_hops: u32,
) -> bool {
    let headers = properties.headers.get_or_insert_with(FieldTable::new);
    let mut history: Vec<FieldValue> = match headers.get("x-received-from") {
        Some(FieldValue::FieldArray(arr)) => arr.clone(),
        _ => Vec::new(),
    };

    if history.len() >= max_hops as usize {
        return false;
    }

    for entry in &history {
        if let FieldValue::FieldTable(tbl) = entry {
            let prev_cluster = tbl.get("cluster-name").and_then(FieldValue::as_str);
            let prev_ex = tbl.get("exchange").and_then(FieldValue::as_str);
            if prev_cluster == Some(local_cluster) && prev_ex == Some(exchange) {
                return false;
            }
        }
    }

    let mut hop = FieldTable::new();
    hop.insert(
        "uri".into(),
        FieldValue::LongString(redact_amqp_uri(upstream_uri)),
    );
    hop.insert(
        "exchange".into(),
        FieldValue::LongString(exchange.to_owned()),
    );
    hop.insert(
        "cluster-name".into(),
        FieldValue::LongString(local_cluster.to_owned()),
    );
    hop.insert("redelivered".into(), FieldValue::Bool(redelivered));
    history.insert(0, FieldValue::FieldTable(hop));

    headers.insert("x-received-from".into(), FieldValue::FieldArray(history));
    true
}

// =========================================================================
// Unified LinkSupervisor (Shovel + Federation)
// =========================================================================

/// Supervises both `ShovelManager` and `FederationManager` for a running `RabbitMqBroker`.
pub struct LinkSupervisor {
    shovel: ShovelManager,
    federation: FederationManager,
}

impl LinkSupervisor {
    pub fn start(
        cfg: &RustMqConfig,
        broker: Arc<RabbitMqBroker>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let shovel = ShovelManager::start(
            cfg.rabbitmq.shovels.clone(),
            Arc::clone(&broker),
            shutdown.clone(),
        );
        let federation = FederationManager::start(
            cfg.rabbitmq.federation_upstreams.clone(),
            broker,
            shutdown,
        );
        Self { shovel, federation }
    }

    pub async fn join(self) {
        self.shovel.join().await;
        self.federation.join().await;
    }
}

// =========================================================================
// Internal Local Broker Helpers
// =========================================================================

struct LocalConnGuard {
    broker: Arc<RabbitMqBroker>,
    conn_id: u64,
}

impl Drop for LocalConnGuard {
    fn drop(&mut self) {
        self.broker.close_connection(self.conn_id);
    }
}

fn subscribe_local_queue(
    broker: &Arc<RabbitMqBroker>,
    vhost: &str,
    user: &str,
    queue: &str,
) -> Result<(u64, mpsc::UnboundedReceiver<(u16, ChannelEvent)>)> {
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: vhost.to_owned(),
        user: user.to_owned(),
        peer_host: "127.0.0.1".into(),
        peer_port: 0,
        client_properties: FieldTable::new(),
        frame_max: CLIENT_FRAME_MAX,
        heartbeat: 0,
    });
    let (tx, rx) = mpsc::unbounded_channel();
    if let Err(e) = broker.open_channel(conn_id, LINK_CHANNEL_ID, tx) {
        broker.close_connection(conn_id);
        return Err(e.into_rustmq_error());
    }
    let _ = broker.set_qos(conn_id, LINK_CHANNEL_ID, 0, 64, false);
    if let Err(e) = broker.basic_consume(
        conn_id,
        LINK_CHANNEL_ID,
        ConsumeOptions {
            queue: queue.to_owned(),
            consumer_tag: String::new(),
            no_local: false,
            no_ack: false,
            exclusive: false,
            arguments: FieldTable::new(),
        },
    ) {
        broker.close_connection(conn_id);
        return Err(e.into_rustmq_error());
    }
    Ok((conn_id, rx))
}

fn subscribe_local_exchange_federation(
    broker: &Arc<RabbitMqBroker>,
    upstream_vhost: &str,
    downstream_vhost: &str,
    user: &str,
    exchange: &str,
    local_cluster: &str,
) -> Result<(u64, mpsc::UnboundedReceiver<(u16, ChannelEvent)>)> {
    let conn_id = broker.register_connection(ConnectionRegistration {
        vhost: upstream_vhost.to_owned(),
        user: user.to_owned(),
        peer_host: "127.0.0.1".into(),
        peer_port: 0,
        client_properties: FieldTable::new(),
        frame_max: CLIENT_FRAME_MAX,
        heartbeat: 0,
    });
    let (tx, rx) = mpsc::unbounded_channel();
    if let Err(e) = broker.open_channel(conn_id, LINK_CHANNEL_ID, tx) {
        broker.close_connection(conn_id);
        return Err(e.into_rustmq_error());
    }
    let qname = format!(
        "federation: {local_cluster} -> {exchange}.{}",
        Uuid::new_v4().simple()
    );
    let declared = match broker.declare_queue(
        Some(conn_id),
        Some(user),
        upstream_vhost,
        &qname,
        QueueDeclareOptions {
            passive: false,
            durable: false,
            exclusive: true,
            auto_delete: true,
            arguments: FieldTable::new(),
        },
    ) {
        Ok(res) => res.queue,
        Err(e) => {
            broker.close_connection(conn_id);
            return Err(e.into_rustmq_error());
        }
    };

    let mut bound = HashSet::new();
    let _ = broker.bind_queue(
        Some(conn_id),
        Some(user),
        upstream_vhost,
        &declared,
        exchange,
        "#",
        FieldTable::new(),
    );
    bound.insert("#".to_owned());
    for b in broker.list_exchange_source_bindings(downstream_vhost, exchange) {
        if bound.insert(b.routing_key.clone()) {
            let _ = broker.bind_queue(
                Some(conn_id),
                Some(user),
                upstream_vhost,
                &declared,
                exchange,
                &b.routing_key,
                FieldTable::new(),
            );
        }
    }

    if let Err(e) = broker.basic_consume(
        conn_id,
        LINK_CHANNEL_ID,
        ConsumeOptions {
            queue: declared,
            consumer_tag: String::new(),
            no_local: false,
            no_ack: false,
            exclusive: false,
            arguments: FieldTable::new(),
        },
    ) {
        broker.close_connection(conn_id);
        return Err(e.into_rustmq_error());
    }
    Ok((conn_id, rx))
}

fn json_str(obj: &serde_json::Map<String, JsonValue>, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(JsonValue::as_str) {
            return Some(s.to_owned());
        }
    }
    None
}

fn json_uri(obj: &serde_json::Map<String, JsonValue>, keys: &[&str]) -> Option<String> {
    for k in keys {
        match obj.get(*k) {
            Some(JsonValue::String(s)) => return Some(s.clone()),
            Some(JsonValue::Array(arr)) => {
                if let Some(first) = arr.first().and_then(JsonValue::as_str) {
                    return Some(first.to_owned());
                }
            }
            _ => {}
        }
    }
    None
}

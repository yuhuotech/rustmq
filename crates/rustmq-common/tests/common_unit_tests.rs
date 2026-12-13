use std::fmt;
use std::fs;
use std::io;
use std::time::Duration;

use rcgen::generate_simple_self_signed;
use rustmq_common::tls::{
    TlsClientOptions, TlsServerOptions, TransportStream, build_tls_acceptor, build_tls_connector,
    cert_der_fingerprint, load_certs, load_private_key, server_name_from_host,
};
use rustmq_common::{ByteSize, RustMqError, parse_delay_duration, parse_delay_levels};
use serde::de::value::{
    BoolDeserializer, Error as DeValueError, I64Deserializer, StrDeserializer, U64Deserializer,
};
use serde::ser::{
    self, Impossible, Serialize, Serializer,
};
use serde::Deserialize;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug)]
struct SerError(String);

impl fmt::Display for SerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SerError {}

impl ser::Error for SerError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

/// Minimal `serde::Serializer` capturing string serialization output for `ByteSize`.
struct StringCaptureSerializer;

impl Serializer for StringCaptureSerializer {
    type Ok = String;
    type Error = SerError;
    type SerializeSeq = Impossible<String, SerError>;
    type SerializeTuple = Impossible<String, SerError>;
    type SerializeTupleStruct = Impossible<String, SerError>;
    type SerializeTupleVariant = Impossible<String, SerError>;
    type SerializeMap = Impossible<String, SerError>;
    type SerializeStruct = Impossible<String, SerError>;
    type SerializeStructVariant = Impossible<String, SerError>;

    fn serialize_bool(self, _v: bool) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected bool".into()))
    }
    fn serialize_i8(self, _v: i8) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected i8".into()))
    }
    fn serialize_i16(self, _v: i16) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected i16".into()))
    }
    fn serialize_i32(self, _v: i32) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected i32".into()))
    }
    fn serialize_i64(self, _v: i64) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected i64".into()))
    }
    fn serialize_u8(self, _v: u8) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected u8".into()))
    }
    fn serialize_u16(self, _v: u16) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected u16".into()))
    }
    fn serialize_u32(self, _v: u32) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected u32".into()))
    }
    fn serialize_u64(self, _v: u64) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected u64".into()))
    }
    fn serialize_f32(self, _v: f32) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected f32".into()))
    }
    fn serialize_f64(self, _v: f64) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected f64".into()))
    }
    fn serialize_char(self, _v: char) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected char".into()))
    }
    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        Ok(v.to_owned())
    }
    fn serialize_bytes(self, _v: &[u8]) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected bytes".into()))
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected none".into()))
    }
    fn serialize_some<T: ?Sized + Serialize>(self, _value: &T) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected some".into()))
    }
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected unit".into()))
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected unit_struct".into()))
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected unit_variant".into()))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected newtype_struct".into()))
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        Err(SerError("unexpected newtype_variant".into()))
    }
    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Err(SerError("unexpected seq".into()))
    }
    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        Err(SerError("unexpected tuple".into()))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        Err(SerError("unexpected tuple_struct".into()))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Err(SerError("unexpected tuple_variant".into()))
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Err(SerError("unexpected map".into()))
    }
    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        Err(SerError("unexpected struct".into()))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Err(SerError("unexpected struct_variant".into()))
    }
}

#[test]
fn byte_size_display_from_as_usize_and_all_units() {
    assert_eq!(ByteSize::from(4096), ByteSize(4096));
    assert_eq!(ByteSize(4096).as_usize().unwrap(), 4096);

    // Display selects exact GiB/MiB/KiB multiples and falls back to raw bytes otherwise.
    assert_eq!(ByteSize(0).to_string(), "0B");
    assert_eq!(ByteSize(1500).to_string(), "1500B");
    assert_eq!(ByteSize(64 * ByteSize::KIB).to_string(), "64KiB");
    assert_eq!(ByteSize(3 * ByteSize::MIB).to_string(), "3MiB");
    assert_eq!(ByteSize(2 * ByteSize::GIB).to_string(), "2GiB");
    assert_eq!(
        ByteSize(ByteSize::GIB + 512).to_string(),
        format!("{}B", ByteSize::GIB + 512)
    );

    // All supported unit aliases (case-insensitive, with whitespace).
    let cases = [
        ("0", 0),
        ("12b", 12),
        ("12B", 12),
        ("2k", 2_000),
        ("2KB", 2_000),
        ("2ki", 2 * ByteSize::KIB),
        ("  2 KiB ", 2 * ByteSize::KIB),
        ("3m", 3_000_000),
        ("3MB", 3_000_000),
        ("3mi", 3 * ByteSize::MIB),
        ("3MiB", 3 * ByteSize::MIB),
        ("4g", 4_000_000_000),
        ("4GB", 4_000_000_000),
        ("4gi", 4 * ByteSize::GIB),
        ("4GiB", 4 * ByteSize::GIB),
        ("5t", 5_000_000_000_000),
        ("5TB", 5_000_000_000_000),
        ("5ti", 5 * ByteSize::TIB),
        ("5TiB", 5 * ByteSize::TIB),
    ];
    for (input, expected) in cases {
        assert_eq!(
            input.parse::<ByteSize>().unwrap().as_u64(),
            expected,
            "failed parsing '{input}'"
        );
    }

    // Numeric overflow during u64 parsing (not just multiplier overflow).
    let parse_overflow = "999999999999999999999999999999B"
        .parse::<ByteSize>()
        .unwrap_err();
    assert!(parse_overflow.to_string().contains("invalid byte size"));
}

#[test]
fn byte_size_serde_serialize_and_deserialize_variants() {
    assert_eq!(
        ByteSize(512 * ByteSize::MIB)
            .serialize(StringCaptureSerializer)
            .unwrap(),
        "512MiB"
    );
    assert_eq!(
        ByteSize(777).serialize(StringCaptureSerializer).unwrap(),
        "777B"
    );

    let from_u64 = ByteSize::deserialize(U64Deserializer::<DeValueError>::new(8192)).unwrap();
    assert_eq!(from_u64, ByteSize(8192));

    let from_i64 = ByteSize::deserialize(I64Deserializer::<DeValueError>::new(1024)).unwrap();
    assert_eq!(from_i64, ByteSize(1024));

    let neg_err = ByteSize::deserialize(I64Deserializer::<DeValueError>::new(-5)).unwrap_err();
    assert!(neg_err.to_string().contains("cannot be negative"));

    let from_str = ByteSize::deserialize(StrDeserializer::<DeValueError>::new("2MiB")).unwrap();
    assert_eq!(from_str, ByteSize(2 * ByteSize::MIB));

    let bad_str = ByteSize::deserialize(StrDeserializer::<DeValueError>::new("2XB")).unwrap_err();
    assert!(bad_str.to_string().contains("invalid byte size unit"));

    let bad_type = ByteSize::deserialize(BoolDeserializer::<DeValueError>::new(true)).unwrap_err();
    assert!(
        bad_type
            .to_string()
            .contains("a non-negative integer or byte size string")
    );
}

#[test]
fn duration_parsing_covers_all_units_and_error_branches() {
    assert_eq!(
        parse_delay_duration("  1d  ").unwrap(),
        Duration::from_secs(86_400)
    );
    assert_eq!(
        parse_delay_duration("3h").unwrap(),
        Duration::from_secs(3 * 3600)
    );
    assert_eq!(
        parse_delay_duration("4m").unwrap(),
        Duration::from_secs(240)
    );

    // Empty / whitespace-only duration.
    assert!(
        parse_delay_duration("")
            .unwrap_err()
            .to_string()
            .contains("cannot be empty")
    );
    assert!(
        parse_delay_duration("   ")
            .unwrap_err()
            .to_string()
            .contains("cannot be empty")
    );

    // Missing number.
    assert!(parse_delay_duration("ms").is_err());

    // Number overflows u64 before multiplier.
    let parse_ovf = parse_delay_duration("99999999999999999999999999s").unwrap_err();
    assert!(parse_ovf.to_string().contains("invalid delay duration"));

    // Valid u64 number that overflows u64 ms upon multiplication.
    let mul_ovf = parse_delay_duration(&format!("{}d", u64::MAX / 1_000)).unwrap_err();
    assert!(mul_ovf.to_string().contains("overflows u64 ms"));

    // Invalid token inside delay levels list propagates error.
    assert!(parse_delay_levels("1s 5s badtoken").is_err());
    assert!(parse_delay_levels("   \t  ").is_err());
}

#[test]
fn rustmq_error_display_covers_all_variants() {
    let cases = [
        (RustMqError::Config("bad cfg".into()), "configuration error: bad cfg"),
        (
            RustMqError::from(io::Error::new(io::ErrorKind::NotFound, "gone")),
            "I/O error: gone",
        ),
        (
            RustMqError::StorageCorrupt("crc mismatch".into()),
            "storage corruption detected: crc mismatch",
        ),
        (
            RustMqError::OffsetOutOfRange {
                requested: 100,
                min_offset: 10,
                max_offset: 50,
            },
            "offset out of range: requested 100, available [10, 50)",
        ),
        (
            RustMqError::RecordTooLarge {
                size: 2048,
                max_size: 1024,
            },
            "record size 2048 exceeds maximum allowed 1024",
        ),
        (RustMqError::Kv("tx failed".into()), "key-value store error: tx failed"),
        (
            RustMqError::Capacity("queue full".into()),
            "capacity limit reached: queue full",
        ),
        (
            RustMqError::Shutdown("closing".into()),
            "component is shutting down: closing",
        ),
        (
            RustMqError::Protocol("bad frame".into()),
            "protocol error: bad frame",
        ),
    ];
    for (err, expected) in cases {
        assert_eq!(err.to_string(), expected);
    }
}

#[tokio::test]
async fn plain_transport_stream_io_and_metadata() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut stream = TransportStream::plain(tcp);
        assert!(!stream.is_tls());
        assert_eq!(stream.peer_cert_fingerprint(), None);

        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
        stream.write_all(b"pong").await.unwrap();
        stream.flush().await.unwrap();
        stream.shutdown().await.unwrap();
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(b"ping").await.unwrap();
    let mut reply = [0u8; 4];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"pong");
    server.await.unwrap();
}

#[tokio::test]
async fn tls_non_mtls_fingerprint_alpn_and_shutdown() {
    let dir = tempdir().unwrap();
    let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    fs::write(&cert_path, certified.cert.pem()).unwrap();
    fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

    let fp = cert_der_fingerprint(certified.cert.der().as_ref());
    assert!(fp.starts_with("x509:sha256:"));
    assert_eq!(fp.len(), "x509:sha256:".len() + 64);

    let acceptor = build_tls_acceptor(&TlsServerOptions {
        cert_path: cert_path.clone(),
        key_path,
        client_ca_path: None,
        alpn_protocols: vec![b"h2".to_vec(), b"amqp/0-9-1".to_vec()],
    })
    .unwrap();
    let connector = build_tls_connector(&TlsClientOptions {
        ca_cert_path: Some(cert_path),
        client_cert_path: None,
        client_key_path: None,
        alpn_protocols: vec![b"h2".to_vec()],
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        let mut stream = TransportStream::server_tls(tls);
        assert!(stream.is_tls());
        assert_eq!(stream.peer_cert_fingerprint(), None);
        let mut buf = [0u8; 2];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");
        stream.write_all(b"ok").await.unwrap();
        stream.flush().await.unwrap();
        stream.shutdown().await.unwrap();
    });

    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut client = connector
        .connect(server_name_from_host("localhost").unwrap(), tcp)
        .await
        .unwrap();
    client.write_all(b"hi").await.unwrap();
    client.flush().await.unwrap();
    let mut reply = [0u8; 2];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"ok");
    server.await.unwrap();
}

#[test]
fn tls_loaders_and_builders_cover_error_branches() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("does-not-exist.pem");

    // Nonexistent cert / key files.
    assert!(
        load_certs(&missing)
            .unwrap_err()
            .to_string()
            .contains("failed to open TLS certificate")
    );
    assert!(
        load_private_key(&missing)
            .unwrap_err()
            .to_string()
            .contains("failed to open TLS private key")
    );

    // Empty / non-PEM files yield "no PEM certificates / no private key".
    let empty_file = dir.path().join("empty.pem");
    fs::write(&empty_file, "plain text without pem markers\n").unwrap();
    assert!(
        load_certs(&empty_file)
            .unwrap_err()
            .to_string()
            .contains("no PEM certificates found")
    );
    assert!(
        load_private_key(&empty_file)
            .unwrap_err()
            .to_string()
            .contains("no private key found")
    );

    // Invalid base64 inside PEM triggers PEM parse error.
    let bad_cert_pem = dir.path().join("bad_cert.pem");
    fs::write(
        &bad_cert_pem,
        "-----BEGIN CERTIFICATE-----\n!!!not-valid-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    assert!(
        load_certs(&bad_cert_pem)
            .unwrap_err()
            .to_string()
            .contains("failed to parse PEM certs")
    );

    let bad_key_pem = dir.path().join("bad_key.pem");
    fs::write(
        &bad_key_pem,
        "-----BEGIN PRIVATE KEY-----\n!!!not-valid-base64!!!\n-----END PRIVATE KEY-----\n",
    )
    .unwrap();
    assert!(
        load_private_key(&bad_key_pem)
            .unwrap_err()
            .to_string()
            .contains("failed to parse PEM private key")
    );

    // Valid base64 PEM containing garbage DER triggers rustls CA/cert validation errors.
    let corrupt_der_cert = dir.path().join("corrupt_der.pem");
    fs::write(
        &corrupt_der_cert,
        "-----BEGIN CERTIFICATE-----\nYWJjZGVm\n-----END CERTIFICATE-----\n",
    )
    .unwrap();

    // Two distinct self-signed certs so cert1 + key2 fails key matching.
    let c1 = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let c2 = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert1 = dir.path().join("c1.pem");
    let key1 = dir.path().join("k1.pem");
    let key2 = dir.path().join("k2.pem");
    fs::write(&cert1, c1.cert.pem()).unwrap();
    fs::write(&key1, c1.signing_key.serialize_pem()).unwrap();
    fs::write(&key2, c2.signing_key.serialize_pem()).unwrap();

    // Acceptor: mismatched cert/key without client CA.
    assert!(
        build_tls_acceptor(&TlsServerOptions {
            cert_path: cert1.clone(),
            key_path: key2.clone(),
            client_ca_path: None,
            alpn_protocols: Vec::new(),
        })
        .err()
        .expect("mismatched cert/key must fail")
        .to_string()
        .contains("invalid server TLS cert/key")
    );

    // Acceptor: mismatched cert/key WITH client CA.
    assert!(
        build_tls_acceptor(&TlsServerOptions {
            cert_path: cert1.clone(),
            key_path: key2.clone(),
            client_ca_path: Some(cert1.clone()),
            alpn_protocols: Vec::new(),
        })
        .err()
        .expect("mismatched cert/key with CA must fail")
        .to_string()
        .contains("invalid server TLS cert/key")
    );

    // Acceptor: corrupt DER in client_ca_path.
    assert!(
        build_tls_acceptor(&TlsServerOptions {
            cert_path: cert1.clone(),
            key_path: key1.clone(),
            client_ca_path: Some(corrupt_der_cert.clone()),
            alpn_protocols: Vec::new(),
        })
        .err()
        .expect("corrupt CA DER must fail")
        .to_string()
        .contains("invalid client CA cert")
    );

    // Connector: ca_cert_path = None succeeds cleanly.
    let _no_ca = build_tls_connector(&TlsClientOptions {
        ca_cert_path: None,
        client_cert_path: None,
        client_key_path: None,
        alpn_protocols: Vec::new(),
    })
    .unwrap();

    // Connector: corrupt DER in ca_cert_path fails.
    assert!(
        build_tls_connector(&TlsClientOptions {
            ca_cert_path: Some(corrupt_der_cert),
            client_cert_path: None,
            client_key_path: None,
            alpn_protocols: Vec::new(),
        })
        .err()
        .expect("corrupt client CA DER must fail")
        .to_string()
        .contains("invalid CA cert")
    );

    // Connector: mismatched client cert/key fails.
    assert!(
        build_tls_connector(&TlsClientOptions {
            ca_cert_path: Some(cert1.clone()),
            client_cert_path: Some(cert1),
            client_key_path: Some(key2),
            alpn_protocols: Vec::new(),
        })
        .err()
        .expect("mismatched client cert/key must fail")
        .to_string()
        .contains("invalid client mTLS cert/key")
    );

    // server_name_from_host valid DNS, IP, and invalid hostnames.
    assert!(server_name_from_host("localhost").is_ok());
    assert!(server_name_from_host("127.0.0.1").is_ok());
    assert!(
        server_name_from_host("invalid host name!")
            .unwrap_err()
            .to_string()
            .contains("invalid TLS server name")
    );
    assert!(server_name_from_host("").is_err());
}

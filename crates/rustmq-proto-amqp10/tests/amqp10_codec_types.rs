use std::io::Cursor;

use bytes::{Bytes, BytesMut};
use rustmq_core_rmq::{
    AmqpError, BasicProperties, DeliveredMessage, FieldTable, FieldValue, reply_code,
};
use rustmq_proto_amqp10::{
    Amqp10Address, Amqp10Error, Amqp10Frame, Amqp10Message, Attach, Begin, Close, DeliveryState,
    Detach, Disposition, End, FRAME_TYPE_AMQP, FRAME_TYPE_SASL, Flow, MessageBody, MessageHeader,
    MessageProperties, Open, Performative, SaslCode, SaslPerformative, Source, Target, Transfer,
    Value, decode_all_values, decode_value, descriptor, encode_value, encode_value_to_bytes,
    error_condition, field_value_to_value, parse_amqp10_address, parse_vhost_hostname, read_frame,
    try_decode_frame, value_to_field_value,
};

// =========================================================================
// Codec Framing: try_decode_frame & read_frame Error / Boundary Paths
// =========================================================================

#[tokio::test]
async fn codec_framing_errors_eof_and_extended_headers() {
    // try_decode_frame: short header (< 8 bytes) returns Ok(None) and keeps bytes
    let mut buf = BytesMut::from(&[0x00, 0x00, 0x00][..]);
    assert!(try_decode_frame(&mut buf, 512).unwrap().is_none());
    assert_eq!(buf.len(), 3);

    // try_decode_frame: partial body (buf.len() < size) returns Ok(None) and keeps bytes
    let mut partial = BytesMut::from(&[0, 0, 0, 12, 2, FRAME_TYPE_AMQP, 0, 0, b'a', b'b'][..]);
    assert!(try_decode_frame(&mut partial, 512).unwrap().is_none());
    assert_eq!(partial.len(), 10);

    // try_decode_frame: doff < 2
    let mut bad_doff = BytesMut::from(&[0, 0, 0, 8, 1, FRAME_TYPE_AMQP, 0, 0][..]);
    assert!(try_decode_frame(&mut bad_doff, 512).is_err());

    // try_decode_frame: size < doff * 4
    let mut small_size = BytesMut::from(&[0, 0, 0, 8, 3, FRAME_TYPE_AMQP, 0, 0][..]);
    assert!(try_decode_frame(&mut small_size, 512).is_err());

    // try_decode_frame: size > max_frame_size
    let mut oversized = BytesMut::from(&[0, 0, 4, 0, 2, FRAME_TYPE_AMQP, 0, 0][..]);
    assert!(try_decode_frame(&mut oversized, 512).is_err());

    // try_decode_frame: unsupported frame type
    let mut bad_type = BytesMut::from(&[0, 0, 0, 8, 2, 0x02, 0, 0][..]);
    assert!(try_decode_frame(&mut bad_type, 512).is_err());

    // try_decode_frame: valid SASL frame
    let sasl_frame = Amqp10Frame {
        frame_type: FRAME_TYPE_SASL,
        channel: 0,
        body: Bytes::from_static(b"sasl"),
    };
    let mut raw_sasl = BytesMut::from(sasl_frame.to_bytes().unwrap().as_ref());
    let decoded_sasl = try_decode_frame(&mut raw_sasl, 512).unwrap().unwrap();
    assert_eq!(decoded_sasl, sasl_frame);

    // read_frame: clean EOF -> Ok(None)
    let mut empty = Cursor::new(Vec::<u8>::new());
    assert!(read_frame(&mut empty, 512).await.unwrap().is_none());

    // read_frame: partial header EOF -> Err
    let mut half_hdr = Cursor::new(vec![0x00, 0x00, 0x00, 0x08]);
    assert!(read_frame(&mut half_hdr, 512).await.is_err());

    // read_frame: doff < 2
    let mut r_bad_doff = Cursor::new(vec![0, 0, 0, 8, 1, FRAME_TYPE_AMQP, 0, 0]);
    assert!(read_frame(&mut r_bad_doff, 512).await.is_err());

    // read_frame: size < header_len
    let mut r_small_size = Cursor::new(vec![0, 0, 0, 8, 3, FRAME_TYPE_AMQP, 0, 0]);
    assert!(read_frame(&mut r_small_size, 512).await.is_err());

    // read_frame: size > max_frame_size
    let mut r_oversized = Cursor::new(vec![0, 0, 4, 0, 2, FRAME_TYPE_AMQP, 0, 0]);
    assert!(read_frame(&mut r_oversized, 512).await.is_err());

    // read_frame: unsupported frame type
    let mut r_bad_type = Cursor::new(vec![0, 0, 0, 8, 2, 0x7f, 0, 0]);
    assert!(read_frame(&mut r_bad_type, 512).await.is_err());

    // read_frame: truncated payload -> UnexpectedEof
    let mut r_trunc = Cursor::new(vec![0, 0, 0, 16, 2, FRAME_TYPE_AMQP, 0, 0, 1, 2, 3]);
    assert!(read_frame(&mut r_trunc, 512).await.is_err());

    // read_frame: extended header (doff = 3 => 4 ext bytes skipped) + body
    let mut ext_raw = Vec::new();
    ext_raw.extend_from_slice(&15u32.to_be_bytes());
    ext_raw.extend_from_slice(&[3, FRAME_TYPE_AMQP, 0, 7]);
    ext_raw.extend_from_slice(&[0xaa, 0xbb, 0xcc, 0xdd]);
    ext_raw.extend_from_slice(b"xyz");
    let mut r_ext = Cursor::new(ext_raw);
    let ext = read_frame(&mut r_ext, 512).await.unwrap().unwrap();
    assert_eq!(ext.channel, 7);
    assert_eq!(ext.body.as_ref(), b"xyz");

    // read_frame: heartbeat frame (size == 8, remaining == 0)
    let mut r_hb = Cursor::new(Amqp10Frame::heartbeat().to_bytes().unwrap().to_vec());
    let hb = read_frame(&mut r_hb, 512).await.unwrap().unwrap();
    assert!(hb.is_empty_heartbeat());
}

// =========================================================================
// Codec Value Accessors & Multiple/Symbol-List Extraction
// =========================================================================

#[test]
fn codec_value_accessors_cover_widening_and_mismatch_branches() {
    assert_eq!(Value::Bool(true).as_bool(), Some(true));
    assert_eq!(Value::Null.as_bool(), None);

    assert_eq!(Value::Ubyte(7).as_u8(), Some(7));
    assert_eq!(Value::Uint(7).as_u8(), None);

    assert_eq!(Value::Ushort(500).as_u16(), Some(500));
    assert_eq!(Value::Ubyte(9).as_u16(), Some(9));
    assert_eq!(Value::Null.as_u16(), None);

    assert_eq!(Value::Uint(100_000).as_u32(), Some(100_000));
    assert_eq!(Value::Ushort(500).as_u32(), Some(500));
    assert_eq!(Value::Ubyte(9).as_u32(), Some(9));
    assert_eq!(Value::Int(9).as_u32(), None);

    assert_eq!(Value::Ulong(10).as_u64(), Some(10));
    assert_eq!(Value::Uint(11).as_u64(), Some(11));
    assert_eq!(Value::Ushort(12).as_u64(), Some(12));
    assert_eq!(Value::Ubyte(13).as_u64(), Some(13));
    assert_eq!(Value::Long(14).as_u64(), None);

    assert_eq!(Value::Long(-100).as_i64(), Some(-100));
    assert_eq!(Value::Int(-200).as_i64(), Some(-200));
    assert_eq!(Value::Short(-300).as_i64(), Some(-300));
    assert_eq!(Value::Byte(-4).as_i64(), Some(-4));
    assert_eq!(Value::Timestamp(1_234_567).as_i64(), Some(1_234_567));
    assert_eq!(Value::Ulong(1).as_i64(), None);

    assert_eq!(Value::String("hi".into()).as_str(), Some("hi"));
    assert_eq!(Value::Symbol("sym".into()).as_str(), Some("sym"));
    assert_eq!(Value::Uint(1).as_str(), None);

    assert_eq!(
        Value::Binary(Bytes::from_static(b"ok")).as_bytes(),
        Some(&Bytes::from_static(b"ok"))
    );
    assert_eq!(Value::String("ok".into()).as_bytes(), None);

    assert!(Value::List(vec![]).as_list().is_some());
    assert!(Value::Null.as_list().is_none());

    assert!(Value::Map(vec![]).as_map().is_some());
    assert!(Value::Null.as_map().is_none());

    assert_eq!(Value::Null.as_symbol_list(), Some(vec![]));
    assert_eq!(
        Value::Symbol("PLAIN".into()).as_symbol_list(),
        Some(vec!["PLAIN".into()])
    );
    assert_eq!(
        Value::String("EXTERNAL".into()).as_symbol_list(),
        Some(vec!["EXTERNAL".into()])
    );
    assert_eq!(
        Value::List(vec![
            Value::Symbol("a".into()),
            Value::String("b".into())
        ])
        .as_symbol_list(),
        Some(vec!["a".into(), "b".into()])
    );
    assert_eq!(Value::List(vec![Value::Uint(1)]).as_symbol_list(), None);
    assert_eq!(Value::Uint(42).as_symbol_list(), None);
}

// =========================================================================
// Codec Array Encoding & Decoding for All Element Types + Error Cases
// =========================================================================

#[test]
fn codec_arrays_roundtrip_all_element_types_and_reject_invalid() {
    let long_bin = Bytes::from(vec![0x55u8; 300]);
    let long_str = "s".repeat(300);
    let long_sym = "y".repeat(300);

    let arrays = vec![
        Value::Array(vec![]),
        Value::Array(vec![Value::Null, Value::Null]),
        Value::Array(vec![Value::Bool(true), Value::Bool(false)]),
        Value::Array(vec![Value::Ubyte(0), Value::Ubyte(255)]),
        Value::Array(vec![Value::Byte(-128), Value::Byte(127)]),
        Value::Array(vec![Value::Ushort(0), Value::Ushort(65_535)]),
        Value::Array(vec![Value::Short(-32_768), Value::Short(32_767)]),
        // smalluint array (0x52) vs full uint array (0x70)
        Value::Array(vec![Value::Uint(0), Value::Uint(255)]),
        Value::Array(vec![Value::Uint(1), Value::Uint(70_000)]),
        // smallulong array (0x53) vs full ulong array (0x80)
        Value::Array(vec![Value::Ulong(0), Value::Ulong(255)]),
        Value::Array(vec![Value::Ulong(1), Value::Ulong(1_000_000_000_000)]),
        Value::Array(vec![Value::Int(-100_000), Value::Int(100_000)]),
        Value::Array(vec![Value::Long(i64::MIN), Value::Long(i64::MAX)]),
        Value::Array(vec![Value::Float(1.25_f32), Value::Float(-2.5_f32)]),
        Value::Array(vec![Value::Double(3.25), Value::Double(-9.5)]),
        Value::Array(vec![Value::Char('A'), Value::Char('λ')]),
        Value::Array(vec![Value::Timestamp(1_000), Value::Timestamp(2_000)]),
        Value::Array(vec![Value::Uuid([0x11; 16]), Value::Uuid([0x22; 16])]),
        // Binary short (0xa0) vs long (0xb0)
        Value::Array(vec![
            Value::Binary(Bytes::from_static(b"hi")),
            Value::Binary(Bytes::from_static(b"there")),
        ]),
        Value::Array(vec![
            Value::Binary(long_bin),
            Value::Binary(Bytes::from_static(b"tail")),
        ]),
        // String short (0xa1) vs long (0xb1)
        Value::Array(vec![Value::String("one".into()), Value::String("two".into())]),
        Value::Array(vec![Value::String(long_str), Value::String("end".into())]),
        // Symbol short (0xa3) vs long (0xb3)
        Value::Array(vec![Value::Symbol("s1".into()), Value::Symbol("s2".into())]),
        Value::Array(vec![Value::Symbol(long_sym), Value::Symbol("s3".into())]),
        // Compound List (0xd0) and Map (0xd1) arrays
        Value::Array(vec![
            Value::List(vec![Value::Uint(1), Value::String("a".into())]),
            Value::List(vec![]),
        ]),
        Value::Array(vec![
            Value::Map(vec![(Value::Symbol("k".into()), Value::Int(9))]),
            Value::Map(vec![]),
        ]),
    ];

    for arr in &arrays {
        let encoded = encode_value_to_bytes(arr).unwrap();
        let mut slice = encoded.as_ref();
        let decoded = decode_value(&mut slice).unwrap();
        assert!(slice.is_empty(), "trailing bytes for {arr:?}");
        assert_eq!(&decoded, arr, "round-trip mismatch for {arr:?}");
    }

    // Nested Array and Described elements inside Array are rejected on encode
    assert!(encode_value_to_bytes(&Value::Array(vec![Value::Array(vec![])])).is_err());
    assert!(
        encode_value_to_bytes(&Value::Array(vec![Value::described_ulong(1, Value::Null)])).is_err()
    );

    // Heterogeneous array elements are rejected on encode
    assert!(
        encode_value_to_bytes(&Value::Array(vec![
            Value::Uint(1),
            Value::String("wrong".into())
        ]))
        .is_err()
    );
}

// =========================================================================
// Codec Decode Edge Cases: Decimals, Truncated, Corrupt, Depth & Budgets
// =========================================================================

#[test]
fn codec_decode_decimals_corrupt_inputs_depths_and_budgets() {
    // Decimal32 (0x74), Decimal64 (0x84), Decimal128 (0x94) decode as raw Binary
    let mut d32: &[u8] = &[0x74, 1, 2, 3, 4];
    assert_eq!(
        decode_value(&mut d32).unwrap(),
        Value::Binary(Bytes::from_static(&[1, 2, 3, 4]))
    );
    let mut d64: &[u8] = &[0x84, 1, 2, 3, 4, 5, 6, 7, 8];
    assert_eq!(
        decode_value(&mut d64).unwrap(),
        Value::Binary(Bytes::from_static(&[1, 2, 3, 4, 5, 6, 7, 8]))
    );
    let mut d128: &[u8] = &[
        0x94, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    ];
    assert_eq!(
        decode_value(&mut d128).unwrap(),
        Value::Binary(Bytes::from_static(&[
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
        ]))
    );

    // Invalid UTF-32 char (surrogate 0x0000D800)
    let mut bad_char: &[u8] = &[0x73, 0x00, 0x00, 0xd8, 0x00];
    assert!(decode_value(&mut bad_char).is_err());

    // Invalid UTF-8 in str8 / sym8 / str32 / sym32
    for raw in [
        &[0xa1, 0x02, 0xff, 0xfe][..],
        &[0xa3, 0x02, 0xff, 0xfe][..],
        &[0xb1, 0, 0, 0, 2, 0xff, 0xfe][..],
        &[0xb3, 0, 0, 0, 2, 0xff, 0xfe][..],
    ] {
        let mut s = raw;
        assert!(decode_value(&mut s).is_err());
    }

    // Truncated inputs & unsupported format codes
    for raw in [
        &[][..],
        &[0x70, 0x00, 0x01][..],
        &[0x80, 0x00, 0x01, 0x02][..],
        &[0x98, 1, 2, 3][..],
        &[0xa0, 0x05, 1, 2][..],
        &[0xff][..],
        &[0x46][..],
    ] {
        let mut s = raw;
        assert!(decode_value(&mut s).is_err(), "expected err for {raw:?}");
    }

    // Compound size-underflow and invalid count errors
    for raw in [
        &[0xc0, 0x00][..],                   // list8 size < 1
        &[0xd0, 0, 0, 0, 3][..],             // list32 size < 4
        &[0xc1, 0x00][..],                   // map8 size < 1
        &[0xd1, 0, 0, 0, 3][..],             // map32 size < 4
        &[0xe0, 0x00][..],                   // array8 size < 1
        &[0xf0, 0, 0, 0, 3][..],             // array32 size < 4
        &[0xc0, 0x02, 0x05, 0x40][..],       // list8 count > remaining bytes
        &[0xc1, 0x02, 0x01, 0x40][..],       // map8 odd count
        &[0xc1, 0x02, 0x04, 0x40][..],       // map8 count > remaining bytes
        &[0xe0, 0x03, 0x05, 0x50, 0x01][..], // array8 non-zero-width count > remaining bytes
    ] {
        let mut s = raw;
        assert!(decode_value(&mut s).is_err(), "expected err for {raw:?}");
    }

    // Described arrays with Binary, Map, and Described descriptors exercise value_clone_cost branches
    let descriptors = vec![
        Value::Binary(Bytes::from_static(b"bin-desc")),
        Value::Map(vec![(
            Value::Symbol("k".into()),
            Value::String("v".into()),
        )]),
        Value::Described(
            Box::new(Value::Ulong(1)),
            Box::new(Value::String("nested".into())),
        ),
    ];
    for desc in descriptors {
        let desc_bytes = encode_value_to_bytes(&desc).unwrap();
        let mut raw = vec![0xf0]; // array32
        let size = (4 + 1 + desc_bytes.len() + 1) as u32;
        raw.extend_from_slice(&size.to_be_bytes());
        raw.extend_from_slice(&2u32.to_be_bytes());
        raw.push(0x00); // described ctor
        raw.extend_from_slice(&desc_bytes);
        raw.push(0x40); // Null element
        let mut cur = raw.as_slice();
        let decoded = decode_value(&mut cur).unwrap();
        assert_eq!(
            decoded,
            Value::Array(vec![
                Value::Described(Box::new(desc.clone()), Box::new(Value::Null)),
                Value::Described(Box::new(desc), Box::new(Value::Null)),
            ])
        );
    }

    // Depth limit on nested described values (> MAX_DECODE_DEPTH = 64)
    let mut deep = Vec::new();
    for _ in 0..65 {
        deep.push(0x00);
        deep.push(0x40);
    }
    deep.push(0x40);
    let mut deep_cur = deep.as_slice();
    assert!(decode_value(&mut deep_cur).is_err());

    // Depth limit on nested described array constructors (> MAX_DECODE_DEPTH = 64)
    let mut deep_ctor = Vec::new();
    for _ in 0..65 {
        deep_ctor.push(0x00);
        deep_ctor.push(0x40);
    }
    deep_ctor.push(0x40);
    let mut arr_deep = vec![0xf0];
    arr_deep.extend_from_slice(&((4 + deep_ctor.len()) as u32).to_be_bytes());
    arr_deep.extend_from_slice(&1u32.to_be_bytes());
    arr_deep.extend_from_slice(&deep_ctor);
    let mut arr_deep_cur = arr_deep.as_slice();
    assert!(decode_value(&mut arr_deep_cur).is_err());

    // DecodeBudget::consume_node exhaustion via 65,537 consecutive Null values
    let many_nulls = vec![0x40u8; 65_537];
    assert!(decode_all_values(&many_nulls).is_err());

    // DecodeBudget::consume_nodes exhaustion mid-array:
    // Descriptor has 501 nodes (list of 500 nulls), each array element is a list32 (0xd0) of
    // 150 nulls. Upfront estimate = 120 * 503 = 60_360 <= remaining budget (~65_030), so upfront
    // passes, then loop drains budget until `consume_nodes(501)` rejects!
    let desc_list = Value::List(vec![Value::Null; 500]);
    let desc_bytes = encode_value_to_bytes(&desc_list).unwrap();
    let elem_count = 120u32;
    let inner_list_nulls = 150u32;
    let mut body = Vec::new();
    body.push(0x00); // described ctor
    body.extend_from_slice(&desc_bytes);
    body.push(0xd0); // list32 element ctor
    for _ in 0..elem_count {
        // list32 body: size = 4 + 150, count = 150, 150 * 0x40
        body.extend_from_slice(&(4 + inner_list_nulls).to_be_bytes());
        body.extend_from_slice(&inner_list_nulls.to_be_bytes());
        body.extend(std::iter::repeat_n(0x40u8, inner_list_nulls as usize));
    }
    let mut arr_budget = vec![0xf0];
    arr_budget.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    arr_budget.extend_from_slice(&elem_count.to_be_bytes());
    arr_budget.extend_from_slice(&body);
    let mut arr_budget_cur = arr_budget.as_slice();
    assert!(decode_value(&mut arr_budget_cur).is_err());
}

// =========================================================================
// Types: Errors, SASL, Source/Target, DeliveryStates, Performatives
// =========================================================================

#[test]
fn types_error_sasl_termini_delivery_states_and_performatives() {
    // Amqp10Error::from_rmq_error mapping for all reply_code variants
    let rmq_cases = [
        (reply_code::ACCESS_REFUSED, error_condition::UNAUTHORIZED_ACCESS),
        (reply_code::NOT_FOUND, error_condition::NOT_FOUND),
        (reply_code::INVALID_PATH, error_condition::NOT_FOUND),
        (reply_code::RESOURCE_LOCKED, error_condition::RESOURCE_LOCKED),
        (reply_code::PRECONDITION_FAILED, error_condition::PRECONDITION_FAILED),
        (reply_code::NOT_ALLOWED, error_condition::NOT_ALLOWED),
        (reply_code::NOT_IMPLEMENTED, error_condition::NOT_IMPLEMENTED),
        (reply_code::CONNECTION_FORCED, error_condition::CONNECTION_FORCED),
        (reply_code::RESOURCE_ERROR, error_condition::RESOURCE_LIMIT_EXCEEDED),
        (reply_code::CONTENT_TOO_LARGE, error_condition::RESOURCE_LIMIT_EXCEEDED),
        (reply_code::INTERNAL_ERROR, error_condition::INTERNAL_ERROR),
    ];
    for (code, expected_cond) in rmq_cases {
        let rmq_err = AmqpError::hard(code, 0, 0, "err-text");
        let mapped = Amqp10Error::from_rmq_error(&rmq_err);
        assert_eq!(mapped.condition, expected_cond);
        assert_eq!(mapped.description.as_deref(), Some("err-text"));
    }

    // Amqp10Error round-trip with info map, symbolic descriptor, and error cases
    let full_err = Amqp10Error {
        condition: error_condition::INVALID_FIELD.into(),
        description: Some("bad field".into()),
        info: Some(vec![(
            Value::Symbol("field".into()),
            Value::String("target".into()),
        )]),
    };
    assert_eq!(Amqp10Error::from_value(&full_err.to_value()).unwrap(), full_err);

    let sym_err_val = Value::Described(
        Box::new(Value::Symbol("amqp:error:list".into())),
        Box::new(Value::List(vec![Value::Symbol("amqp:not-found".into())])),
    );
    let sym_err = Amqp10Error::from_value(&sym_err_val).unwrap();
    assert_eq!(sym_err.condition, "amqp:not-found");

    // Non-described, wrong descriptor, non-ulong/symbol descriptor, missing condition
    assert!(Amqp10Error::from_value(&Value::Null).is_err());
    assert!(
        Amqp10Error::from_value(&Value::described_ulong(descriptor::OPEN, Value::List(vec![])))
            .is_err()
    );
    assert!(
        Amqp10Error::from_value(&Value::Described(
            Box::new(Value::Uint(0x1d)),
            Box::new(Value::List(vec![Value::Symbol("x".into())])),
        ))
        .is_err()
    );
    assert!(
        Amqp10Error::from_value(&Value::described_ulong(descriptor::ERROR, Value::List(vec![])))
            .is_err()
    );

    // SaslCode::from_u8 all valid & invalid values
    assert_eq!(SaslCode::from_u8(0).unwrap(), SaslCode::Ok);
    assert_eq!(SaslCode::from_u8(1).unwrap(), SaslCode::Auth);
    assert_eq!(SaslCode::from_u8(2).unwrap(), SaslCode::Sys);
    assert_eq!(SaslCode::from_u8(3).unwrap(), SaslCode::SysPerm);
    assert_eq!(SaslCode::from_u8(4).unwrap(), SaslCode::SysTemp);
    assert!(SaslCode::from_u8(5).is_err());

    // All 5 SaslPerformative round-trips
    let sasl_cases = [
        SaslPerformative::Mechanisms {
            mechanisms: vec!["PLAIN".into(), "EXTERNAL".into()],
        },
        SaslPerformative::Init {
            mechanism: "PLAIN".into(),
            initial_response: Some(Bytes::from_static(b"\0u\0p")),
            hostname: Some("vhost:/".into()),
        },
        SaslPerformative::Challenge {
            challenge: Bytes::from_static(b"nonce-123"),
        },
        SaslPerformative::Response {
            response: Bytes::from_static(b"digest-456"),
        },
        SaslPerformative::Outcome {
            code: SaslCode::SysTemp,
            additional_data: Some(Bytes::from_static(b"extra")),
        },
    ];
    for sp in &sasl_cases {
        let raw = sp.encode().unwrap();
        let dec = SaslPerformative::decode(&raw).unwrap();
        assert_eq!(&dec, sp);
    }

    // SaslPerformative decode errors: missing required fields & unknown descriptor
    for bad in [
        Value::described_ulong(descriptor::SASL_MECHANISMS, Value::List(vec![])),
        Value::described_ulong(descriptor::SASL_INIT, Value::List(vec![])),
        Value::described_ulong(descriptor::SASL_CHALLENGE, Value::List(vec![])),
        Value::described_ulong(descriptor::SASL_RESPONSE, Value::List(vec![])),
        Value::described_ulong(descriptor::SASL_OUTCOME, Value::List(vec![])),
        Value::described_ulong(0x99, Value::List(vec![])),
    ] {
        assert!(SaslPerformative::from_value(&bad).is_err());
    }

    // Source & Target full fields round-trip + wrong descriptor error
    let full_source = Source {
        address: Some("/queues/src.q".into()),
        durable: 2,
        expiry_policy: Some("session-end".into()),
        timeout: 30,
        dynamic: true,
        distribution_mode: Some("move".into()),
        capabilities: vec!["queue".into(), "shared".into()],
    };
    assert_eq!(
        Source::from_value(&full_source.to_value()).unwrap(),
        full_source
    );
    assert!(
        Source::from_value(&Value::described_ulong(descriptor::TARGET, Value::List(vec![])))
            .is_err()
    );

    let full_target = Target {
        address: Some("/queues/tgt.q".into()),
        durable: 1,
        expiry_policy: Some("link-detach".into()),
        timeout: 15,
        dynamic: true,
        capabilities: vec!["topic".into()],
    };
    assert_eq!(
        Target::from_value(&full_target.to_value()).unwrap(),
        full_target
    );
    assert!(
        Target::from_value(&Value::described_ulong(descriptor::SOURCE, Value::List(vec![])))
            .is_err()
    );

    // DeliveryState Modified with annotations + error branches
    let mod_state = DeliveryState::Modified {
        delivery_failed: Some(true),
        undeliverable_here: Some(false),
        message_annotations: Some(vec![(
            Value::Symbol("x-opt-retry".into()),
            Value::Uint(2),
        )]),
    };
    assert_eq!(
        DeliveryState::from_value(&mod_state.to_value()).unwrap(),
        mod_state
    );
    // Received missing section-number / section-offset, and unknown DeliveryState descriptor
    assert!(
        DeliveryState::from_value(&Value::described_ulong(
            descriptor::RECEIVED,
            Value::List(vec![])
        ))
        .is_err()
    );
    assert!(
        DeliveryState::from_value(&Value::described_ulong(
            descriptor::RECEIVED,
            Value::List(vec![Value::Uint(1)])
        ))
        .is_err()
    );
    assert!(
        DeliveryState::from_value(&Value::described_ulong(0x99, Value::List(vec![]))).is_err()
    );

    // Full-field Performative round-trips (exercising desired_capabilities, incomplete_unsettled,
    // resume/aborted/batchable, closed=false, errors)
    let perfs = [
        Performative::Open(Open {
            container_id: "c1".into(),
            hostname: Some("vhost:demo".into()),
            max_frame_size: Some(65_536),
            channel_max: Some(128),
            idle_time_out: Some(30_000),
            offered_capabilities: vec!["ANONYMOUS-RELAY".into()],
            desired_capabilities: vec!["DELAYED-DELIVERY".into()],
            properties: Some(vec![(
                Value::Symbol("product".into()),
                Value::String("test".into()),
            )]),
        }),
        Performative::Begin(Begin {
            remote_channel: Some(1),
            next_outgoing_id: 10,
            incoming_window: 100,
            outgoing_window: 200,
            handle_max: Some(1024),
        }),
        Performative::Attach(Attach {
            name: "link-1".into(),
            handle: 3,
            role: true,
            snd_settle_mode: Some(2),
            rcv_settle_mode: Some(1),
            source: Some(full_source),
            target: Some(full_target),
            target_is_coordinator: false,
            incomplete_unsettled: true,
            initial_delivery_count: Some(5),
            max_message_size: Some(1_048_576),
        }),
        Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 50,
            next_outgoing_id: 2,
            outgoing_window: 60,
            handle: Some(3),
            delivery_count: Some(4),
            link_credit: Some(10),
            available: Some(7),
            drain: true,
            echo: true,
        }),
        Performative::Transfer(Transfer {
            handle: 3,
            delivery_id: Some(9),
            delivery_tag: Some(Bytes::from_static(b"tag")),
            message_format: Some(0),
            settled: Some(true),
            more: true,
            rcv_settle_mode: Some(1),
            state: Some(DeliveryState::Accepted),
            resume: true,
            aborted: true,
            batchable: true,
        }),
        Performative::Disposition(Disposition {
            role: true,
            first: 1,
            last: Some(5),
            settled: true,
            state: Some(DeliveryState::Released),
            batchable: true,
        }),
        Performative::Detach(Detach {
            handle: 3,
            closed: false,
            error: None,
        }),
        Performative::Detach(Detach {
            handle: 4,
            closed: true,
            error: Some(Amqp10Error::new(error_condition::NOT_FOUND, "gone")),
        }),
        Performative::End(End {
            error: Some(Amqp10Error::new(error_condition::ILLEGAL_STATE, "end")),
        }),
        Performative::Close(Close {
            error: Some(Amqp10Error::new(error_condition::CONNECTION_FORCED, "bye")),
        }),
    ];
    for p in &perfs {
        let raw = p.encode().unwrap();
        let (dec, trailing) = Performative::decode_with_payload(&raw).unwrap();
        assert!(trailing.is_empty());
        assert_eq!(&dec, p);
    }

    // Performative missing required fields & unknown descriptor error branches
    for bad in [
        Value::described_ulong(descriptor::OPEN, Value::List(vec![])),
        Value::described_ulong(descriptor::BEGIN, Value::List(vec![Value::Null])),
        Value::described_ulong(
            descriptor::BEGIN,
            Value::List(vec![Value::Null, Value::Uint(0)]),
        ),
        Value::described_ulong(
            descriptor::BEGIN,
            Value::List(vec![Value::Null, Value::Uint(0), Value::Uint(1)]),
        ),
        Value::described_ulong(descriptor::ATTACH, Value::List(vec![])),
        Value::described_ulong(
            descriptor::ATTACH,
            Value::List(vec![Value::String("n".into())]),
        ),
        Value::described_ulong(
            descriptor::ATTACH,
            Value::List(vec![Value::String("n".into()), Value::Uint(0)]),
        ),
        Value::described_ulong(descriptor::FLOW, Value::List(vec![Value::Null])),
        Value::described_ulong(
            descriptor::FLOW,
            Value::List(vec![Value::Null, Value::Uint(1)]),
        ),
        Value::described_ulong(
            descriptor::FLOW,
            Value::List(vec![Value::Null, Value::Uint(1), Value::Uint(2)]),
        ),
        Value::described_ulong(descriptor::TRANSFER, Value::List(vec![])),
        Value::described_ulong(descriptor::DISPOSITION, Value::List(vec![])),
        Value::described_ulong(
            descriptor::DISPOSITION,
            Value::List(vec![Value::Bool(true)]),
        ),
        Value::described_ulong(descriptor::DETACH, Value::List(vec![])),
        Value::described_ulong(0x99, Value::List(vec![])),
    ] {
        assert!(Performative::from_value(&bad).is_err());
    }
}

// =========================================================================
// Types: Message Sections, Broker Conversions & Address/VHost Parsing
// =========================================================================

#[test]
fn types_message_sections_broker_parts_field_values_and_addresses() {
    // 1) Empty Data body encodes as a single empty Data section; body_bytes() on empty vec -> empty
    let empty_msg = Amqp10Message::default();
    assert!(empty_msg.body_bytes().unwrap().is_empty());
    let enc_empty = empty_msg.encode().unwrap();
    let dec_empty = Amqp10Message::decode(&enc_empty).unwrap();
    assert_eq!(dec_empty.body, MessageBody::Data(vec![Bytes::new()]));

    // 2) AmqpSequence encode, decode, and body_bytes()
    let seq_msg = Amqp10Message {
        body: MessageBody::AmqpSequence(vec![
            vec![Value::Uint(1), Value::String("a".into())],
            vec![Value::Bool(true)],
        ]),
        ..Default::default()
    };
    let enc_seq = seq_msg.encode().unwrap();
    let dec_seq = Amqp10Message::decode(&enc_seq).unwrap();
    assert_eq!(dec_seq, seq_msg);
    assert!(!dec_seq.body_bytes().unwrap().is_empty());

    // 3) AmqpValue body_bytes() for Binary, Symbol, Null, and complex/numeric Value
    let bin_val_msg = Amqp10Message {
        body: MessageBody::AmqpValue(Value::Binary(Bytes::from_static(b"raw-bin"))),
        ..Default::default()
    };
    assert_eq!(bin_val_msg.body_bytes().unwrap().as_ref(), b"raw-bin");

    let sym_val_msg = Amqp10Message {
        body: MessageBody::AmqpValue(Value::Symbol("sym-val".into())),
        ..Default::default()
    };
    assert_eq!(sym_val_msg.body_bytes().unwrap().as_ref(), b"sym-val");

    let null_val_msg = Amqp10Message {
        body: MessageBody::AmqpValue(Value::Null),
        ..Default::default()
    };
    assert!(null_val_msg.body_bytes().unwrap().is_empty());

    let int_val_msg = Amqp10Message {
        body: MessageBody::AmqpValue(Value::Int(42)),
        ..Default::default()
    };
    let int_bytes = int_val_msg.body_bytes().unwrap();
    let mut sl = int_bytes.as_ref();
    assert_eq!(decode_value(&mut sl).unwrap(), Value::Int(42));

    // 4) Header-only message (no body section at all) decodes cleanly with empty default body
    let hdr_only = encode_value_to_bytes(&MessageHeader::default().to_value()).unwrap();
    let dec_hdr_only = Amqp10Message::decode(&hdr_only).unwrap();
    assert!(dec_hdr_only.header.is_some());
    assert_eq!(dec_hdr_only.body, MessageBody::Data(vec![]));

    // 5) Amqp10Message::decode error branches for invalid section payloads
    let invalid_sections = [
        Value::described_ulong(descriptor::DELIVERY_ANNOTATIONS, Value::List(vec![])),
        Value::described_ulong(descriptor::MESSAGE_ANNOTATIONS, Value::List(vec![])),
        Value::described_ulong(descriptor::APPLICATION_PROPERTIES, Value::List(vec![])),
        Value::described_ulong(
            descriptor::APPLICATION_PROPERTIES,
            Value::Map(vec![(Value::Uint(1), Value::String("bad-key".into()))]),
        ),
        Value::described_ulong(descriptor::DATA, Value::String("not-binary".into())),
        Value::described_ulong(
            descriptor::AMQP_SEQUENCE,
            Value::Binary(Bytes::from_static(b"not-list")),
        ),
        Value::described_ulong(descriptor::FOOTER, Value::List(vec![])),
        Value::described_ulong(0x79, Value::Null),
    ];
    for sec in invalid_sections {
        let mut raw = BytesMut::new();
        encode_value(&sec, &mut raw).unwrap();
        assert!(Amqp10Message::decode(&raw).is_err(), "expected err for {sec:?}");
    }

    // 6) to_broker_parts(): durable=false, ttl, user_id, positive/negative creation_time,
    //    message_annotations merge precedence, and all value_to_id_string branches
    let id_variants = [
        (Value::Ulong(12345), "12345".to_owned()),
        (Value::Uint(678), "678".to_owned()),
        (
            Value::Uuid([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc,
                0xdd, 0xee, 0xff,
            ]),
            "00112233-4455-6677-8899-aabbccddeeff".to_owned(),
        ),
        (Value::Binary(Bytes::from_static(b"bin-id")), "bin-id".to_owned()),
        (Value::Int(-7), "Int(-7)".to_owned()),
    ];
    for (id_val, expected_id) in id_variants {
        let m = Amqp10Message {
            header: Some(MessageHeader {
                durable: Some(false),
                priority: Some(2),
                ttl: Some(15_000),
                ..Default::default()
            }),
            message_annotations: Some(vec![
                (Value::Symbol("k-shared".into()), Value::String("from-ma".into())),
                (Value::Symbol("k-only-ma".into()), Value::Uint(99)),
                (Value::Uint(1), Value::String("non-str-key-ignored".into())),
            ]),
            properties: Some(MessageProperties {
                message_id: Some(id_val.clone()),
                user_id: Some(Bytes::from_static(b"alice")),
                correlation_id: Some(id_val),
                creation_time: Some(1_700_000_000_500),
                ..Default::default()
            }),
            application_properties: Some(vec![(
                "k-shared".into(),
                Value::String("from-ap".into()),
            )]),
            body: MessageBody::Data(vec![Bytes::from_static(b"payload")]),
            ..Default::default()
        };
        let (bp, body) = m.to_broker_parts().unwrap();
        assert_eq!(body.as_ref(), b"payload");
        assert_eq!(bp.delivery_mode, Some(1));
        assert_eq!(bp.expiration.as_deref(), Some("15000"));
        assert_eq!(bp.message_id.as_deref(), Some(expected_id.as_str()));
        assert_eq!(bp.correlation_id.as_deref(), Some(expected_id.as_str()));
        assert_eq!(bp.user_id.as_deref(), Some("alice"));
        assert_eq!(bp.timestamp, Some(1_700_000_000));
        let hdrs = bp.headers.unwrap();
        assert_eq!(hdrs.get("k-shared").and_then(FieldValue::as_str), Some("from-ap"));
        assert_eq!(hdrs.get("k-only-ma"), Some(&FieldValue::LongUint(99)));
    }

    // Negative creation_time -> timestamp None
    let neg_ts_msg = Amqp10Message {
        properties: Some(MessageProperties {
            creation_time: Some(-5_000),
            ..Default::default()
        }),
        ..Default::default()
    };
    let (bp_neg, _) = neg_ts_msg.to_broker_parts().unwrap();
    assert_eq!(bp_neg.timestamp, None);

    // 7) from_delivered(): empty routing_key uses kind; empty FieldTable headers -> None
    let delivered = DeliveredMessage {
        consumer_tag: "c1".into(),
        delivery_tag: 7,
        redelivered: false,
        exchange: "ex".into(),
        routing_key: String::new(),
        properties: BasicProperties {
            kind: Some("fallback-subj".into()),
            user_id: Some("bob".into()),
            reply_to: Some("/queues/rep".into()),
            correlation_id: Some("c-1".into()),
            expiration: Some("3000".into()),
            headers: Some(FieldTable::new()),
            ..Default::default()
        },
        body: Bytes::from_static(b"body"),
        queue_name: "q".into(),
        message_id: 1,
    };
    let amqp_del = Amqp10Message::from_delivered(&delivered);
    assert_eq!(
        amqp_del.properties.as_ref().unwrap().subject.as_deref(),
        Some("fallback-subj")
    );
    assert_eq!(
        amqp_del.properties.as_ref().unwrap().user_id.as_deref(),
        Some(b"bob".as_slice())
    );
    assert_eq!(amqp_del.header.as_ref().unwrap().ttl, Some(3000));
    assert!(amqp_del.application_properties.is_none());
    assert_eq!(amqp_del.body, MessageBody::Data(vec![Bytes::from_static(b"body")]));

    // 7b) Native RabbitMQ 4.0 AMQP 1.0 body section fidelity: AmqpValue & AmqpSequence round-trip
    for orig_body in [
        MessageBody::AmqpValue(Value::String("native-amqp-value".into())),
        MessageBody::AmqpSequence(vec![vec![Value::String("s1".into()), Value::Int(42)]]),
    ] {
        let src = Amqp10Message {
            body: orig_body.clone(),
            ..Default::default()
        };
        let (props, raw_body) = src.to_broker_parts().unwrap();
        assert!(props.amqp10_body_section.is_some());
        let roundtrip = Amqp10Message::from_delivered(&DeliveredMessage {
            consumer_tag: "c-rt".into(),
            delivery_tag: 8,
            redelivered: false,
            exchange: String::new(),
            routing_key: "q".into(),
            properties: props,
            body: raw_body,
            queue_name: "q".into(),
            message_id: 2,
        });
        assert_eq!(roundtrip.body, orig_body);
    }
    // Corrupt amqp10_body_section falls back cleanly to Data section
    let corrupt_del = Amqp10Message::from_delivered(&DeliveredMessage {
        consumer_tag: "c-bad".into(),
        delivery_tag: 9,
        redelivered: false,
        exchange: String::new(),
        routing_key: "q".into(),
        properties: BasicProperties {
            amqp10_body_section: Some(vec![0xff, 0xff]),
            ..Default::default()
        },
        body: Bytes::from_static(b"fallback-bytes"),
        queue_name: "q".into(),
        message_id: 3,
    });
    assert_eq!(
        corrupt_del.body,
        MessageBody::Data(vec![Bytes::from_static(b"fallback-bytes")])
    );

    // 7c) OASIS AMQP 1.0 §3.2.4 & §3.2.5: explicit Properties.subject must not be clobbered by
    // queue routing_key, and compound headers (e.g. x-death) must be placed in message_annotations.
    let mut mixed_hdrs = FieldTable::new();
    mixed_hdrs.insert("tenant".into(), FieldValue::LongString("acme".into()));
    let mut death_entry = FieldTable::new();
    death_entry.insert("reason".into(), FieldValue::LongString("rejected".into()));
    mixed_hdrs.insert(
        "x-death".into(),
        FieldValue::FieldArray(vec![FieldValue::FieldTable(death_entry)]),
    );
    let dlq_del = Amqp10Message::from_delivered(&DeliveredMessage {
        consumer_tag: "c-dlq".into(),
        delivery_tag: 10,
        redelivered: false,
        exchange: String::new(),
        routing_key: "queue.name.should.not.overwrite".into(),
        properties: BasicProperties {
            kind: Some("order.created".into()),
            headers: Some(mixed_hdrs),
            ..Default::default()
        },
        body: Bytes::from_static(b"dlq-body"),
        queue_name: "queue.name.should.not.overwrite".into(),
        message_id: 4,
    });
    assert_eq!(
        dlq_del.properties.as_ref().unwrap().subject.as_deref(),
        Some("order.created")
    );
    let app = dlq_del.application_properties.as_ref().unwrap();
    assert_eq!(app.len(), 1);
    assert_eq!(app[0], ("tenant".into(), Value::String("acme".into())));
    let anns = dlq_del.message_annotations.as_ref().unwrap();
    assert!(anns.iter().any(|(k, _)| *k == Value::Symbol("x-death".into())));

    // 8) Exhaustive value_to_field_value & field_value_to_value conversions
    assert_eq!(value_to_field_value(&Value::Null), FieldValue::Void);
    assert_eq!(value_to_field_value(&Value::Bool(true)), FieldValue::Bool(true));
    assert_eq!(value_to_field_value(&Value::Byte(-5)), FieldValue::ShortShortInt(-5));
    assert_eq!(value_to_field_value(&Value::Ubyte(5)), FieldValue::ShortShortUint(5));
    assert_eq!(value_to_field_value(&Value::Short(-500)), FieldValue::ShortInt(-500));
    assert_eq!(value_to_field_value(&Value::Ushort(500)), FieldValue::ShortUint(500));
    assert_eq!(value_to_field_value(&Value::Int(-90_000)), FieldValue::LongInt(-90_000));
    assert_eq!(value_to_field_value(&Value::Uint(90_000)), FieldValue::LongUint(90_000));
    assert_eq!(value_to_field_value(&Value::Long(-9_000_000_000)), FieldValue::LongLongInt(-9_000_000_000));
    assert_eq!(value_to_field_value(&Value::Ulong(42)), FieldValue::LongLongInt(42));
    assert_eq!(
        value_to_field_value(&Value::Ulong(u64::MAX)),
        FieldValue::LongString(u64::MAX.to_string())
    );
    assert_eq!(value_to_field_value(&Value::Float(1.5)), FieldValue::Float(1.5));
    assert_eq!(value_to_field_value(&Value::Double(2.5)), FieldValue::Double(2.5));
    assert_eq!(value_to_field_value(&Value::Char('Z')), FieldValue::LongString("Z".into()));
    assert_eq!(value_to_field_value(&Value::Timestamp(-100)), FieldValue::Timestamp(0));
    assert_eq!(
        value_to_field_value(&Value::Uuid([0; 16])),
        FieldValue::LongString("00000000-0000-0000-0000-000000000000".into())
    );
    assert_eq!(
        value_to_field_value(&Value::Binary(Bytes::from_static(b"ab"))),
        FieldValue::ByteArray(vec![b'a', b'b'])
    );
    assert_eq!(
        value_to_field_value(&Value::Symbol("sym".into())),
        FieldValue::LongString("sym".into())
    );
    assert_eq!(
        value_to_field_value(&Value::Array(vec![Value::Bool(false)])),
        FieldValue::FieldArray(vec![FieldValue::Bool(false)])
    );
    let mapped = value_to_field_value(&Value::Map(vec![
        (Value::String("a".into()), Value::Int(1)),
        (Value::Uint(2), Value::Bool(true)),
    ]));
    match mapped {
        FieldValue::FieldTable(tbl) => {
            assert_eq!(tbl.get("a"), Some(&FieldValue::LongInt(1)));
            assert_eq!(tbl.get("2"), Some(&FieldValue::Bool(true)));
        }
        other => panic!("expected FieldTable, got {other:?}"),
    }
    assert_eq!(
        value_to_field_value(&Value::described_ulong(1, Value::Uint(7))),
        FieldValue::LongUint(7)
    );

    assert_eq!(field_value_to_value(&FieldValue::Bool(false)), Value::Bool(false));
    assert_eq!(field_value_to_value(&FieldValue::ShortShortInt(-1)), Value::Byte(-1));
    assert_eq!(field_value_to_value(&FieldValue::ShortShortUint(1)), Value::Ubyte(1));
    assert_eq!(field_value_to_value(&FieldValue::ShortInt(-2)), Value::Short(-2));
    assert_eq!(field_value_to_value(&FieldValue::ShortUint(2)), Value::Ushort(2));
    assert_eq!(field_value_to_value(&FieldValue::LongInt(-3)), Value::Int(-3));
    assert_eq!(field_value_to_value(&FieldValue::LongUint(3)), Value::Uint(3));
    assert_eq!(field_value_to_value(&FieldValue::LongLongInt(-4)), Value::Long(-4));
    assert_eq!(field_value_to_value(&FieldValue::Float(1.5)), Value::Float(1.5));
    assert_eq!(field_value_to_value(&FieldValue::Double(2.5)), Value::Double(2.5));
    assert_eq!(
        field_value_to_value(&FieldValue::Decimal { scale: 2, value: 12345 }),
        Value::Double(123.45)
    );
    assert_eq!(
        field_value_to_value(&FieldValue::FieldArray(vec![FieldValue::Void])),
        Value::List(vec![Value::Null])
    );
    assert_eq!(
        field_value_to_value(&FieldValue::Timestamp(u64::MAX)),
        Value::Timestamp(i64::MAX)
    );
    let mut sub_tbl = FieldTable::new();
    sub_tbl.insert("k".into(), FieldValue::ByteArray(vec![9, 8]));
    assert_eq!(
        field_value_to_value(&FieldValue::FieldTable(sub_tbl)),
        Value::Map(vec![(
            Value::String("k".into()),
            Value::Binary(Bytes::from_static(&[9, 8]))
        )])
    );
    assert_eq!(field_value_to_value(&FieldValue::Void), Value::Null);
    assert_eq!(
        field_value_to_value(&FieldValue::ByteArray(vec![1, 2])),
        Value::Binary(Bytes::from_static(&[1, 2]))
    );

    // 9) VHost & AMQP 1.0 address parsing edge cases + percent_decode hex branches
    assert_eq!(parse_vhost_hostname(Some("vhost:"), "/"), "/");
    assert_eq!(parse_vhost_hostname(Some("vhost:a%2fb"), "/"), "a/b");
    assert!(parse_amqp10_address("").is_err());
    assert!(parse_amqp10_address("/queues/").is_err());
    assert!(parse_amqp10_address("/unknown/foo").is_err());
    assert_eq!(
        parse_amqp10_address("/amq/queue/q1").unwrap(),
        Amqp10Address::Queue("q1".into())
    );
    assert_eq!(
        parse_amqp10_address("/queue/q2").unwrap(),
        Amqp10Address::Queue("q2".into())
    );
    assert_eq!(
        parse_amqp10_address("/queues/bad%zzhex").unwrap(),
        Amqp10Address::Queue("bad%zzhex".into())
    );
    assert_eq!(
        parse_amqp10_address("/exchanges/amq.default").unwrap(),
        Amqp10Address::Exchange {
            exchange: String::new(),
            routing_key: None,
        }
    );
    assert_eq!(
        parse_amqp10_address("/exchange/amq.direct/").unwrap(),
        Amqp10Address::Exchange {
            exchange: "amq.direct".into(),
            routing_key: None,
        }
    );
}

//! Round-trip, golden-bytes, page-full, and decoder-rejection tests for the
//! MVP Flink `BinaryRowData` <-> Arrow `RecordBatch` codec.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, RecordBatchOptions,
    StringArray,
};
use arrow_schema::{DataType, Schema};

use flink_row_core::schema::Field;
use flink_row_core::{CodecError, FieldType, FlinkRowCodec, RowSchema};

fn field(name: &str, ty: FieldType, nullable: bool) -> Field {
    Field {
        name: name.to_string(),
        ty,
        nullable,
    }
}

fn roundtrip(schema: RowSchema, batch: &RecordBatch) -> RecordBatch {
    let codec = FlinkRowCodec::new(schema).unwrap();
    let mut page = vec![0u8; 1 << 20];
    let n = codec.encode_batch(batch, &mut page).unwrap();
    assert_eq!(n, batch.num_rows(), "page must fit the whole batch");
    codec.decode_page(&page).unwrap()
}

/// Build a batch covering every MVP type, two rows non-null + one row all-null.
fn all_types_batch() -> (RowSchema, RecordBatch) {
    let schema = RowSchema {
        fields: vec![
            field("b", FieldType::Boolean, true),
            field("i8", FieldType::TinyInt, true),
            field("i16", FieldType::SmallInt, true),
            field("i32", FieldType::Int, true),
            field("i64", FieldType::BigInt, true),
            field("f32", FieldType::Float, true),
            field("f64", FieldType::Double, true),
            field("d", FieldType::Date, true),
            field("s", FieldType::String, true),
            field("bin", FieldType::Binary, true),
            field(
                "dec",
                FieldType::Decimal {
                    precision: 18,
                    scale: 2,
                },
                true,
            ),
        ],
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Int8Array::from(vec![Some(-128), Some(127), None])),
        Arc::new(Int16Array::from(vec![Some(-32768), Some(32767), None])),
        Arc::new(Int32Array::from(vec![Some(i32::MIN), Some(i32::MAX), None])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX), None])),
        Arc::new(Float32Array::from(vec![
            Some(f32::from_bits(0x7fc0_0001)), // NaN with payload
            Some(-0.0f32),
            None,
        ])),
        Arc::new(Float64Array::from(vec![
            Some(f64::from_bits(0x7ff8_0000_0000_0001)), // NaN with payload
            Some(-0.0f64),
            None,
        ])),
        Arc::new(Date32Array::from(vec![Some(-719162), Some(20000), None])),
        Arc::new(StringArray::from(vec![Some("hello"), Some(""), None])),
        Arc::new(BinaryArray::from(vec![
            Some(&b"\x00\xff\x10"[..]),
            Some(&b""[..]),
            None,
        ])),
        Arc::new(
            Decimal128Array::from(vec![Some(-123456789012345678), Some(42), None])
                .with_precision_and_scale(18, 2)
                .unwrap(),
        ),
    ];
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    (schema, batch)
}

#[test]
fn roundtrip_all_types_null_and_non_null() {
    let (schema, batch) = all_types_batch();
    let decoded = roundtrip(schema, &batch);
    assert_eq!(batch, decoded);
}

#[test]
fn roundtrip_float_bits_exact() {
    let (schema, batch) = all_types_batch();
    let decoded = roundtrip(schema, &batch);
    let in_f32 = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    let out_f32 = decoded
        .column(5)
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    for i in 0..in_f32.len() {
        if !in_f32.is_null(i) {
            assert_eq!(in_f32.value(i).to_bits(), out_f32.value(i).to_bits());
        }
    }
    let in_f64 = batch
        .column(6)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let out_f64 = decoded
        .column(6)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    for i in 0..in_f64.len() {
        if !in_f64.is_null(i) {
            assert_eq!(in_f64.value(i).to_bits(), out_f64.value(i).to_bits());
        }
    }
}

#[test]
fn roundtrip_string_binary_length_boundaries() {
    for len in [0usize, 1, 6, 7, 8, 9, 100] {
        let schema = RowSchema {
            fields: vec![
                field("s", FieldType::String, true),
                field("b", FieldType::Binary, true),
            ],
        };
        let s = "x".repeat(len);
        let b = vec![0xabu8; len];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some(s.as_str()), None])),
            Arc::new(BinaryArray::from(vec![Some(&b[..]), None])),
        ];
        let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
        let decoded = roundtrip(schema, &batch);
        assert_eq!(batch, decoded, "length {len} round-trip");
    }
}

#[test]
fn roundtrip_decimal_compact_extremes() {
    let schema = RowSchema {
        fields: vec![field(
            "dec",
            FieldType::Decimal {
                precision: 18,
                scale: 4,
            },
            true,
        )],
    };
    let columns: Vec<ArrayRef> = vec![Arc::new(
        Decimal128Array::from(vec![
            Some(i64::MIN as i128),
            Some(i64::MAX as i128),
            Some(-1),
            Some(0),
            None,
        ])
        .with_precision_and_scale(18, 4)
        .unwrap(),
    )];
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    let decoded = roundtrip(schema, &batch);
    assert_eq!(batch, decoded);
}

#[test]
fn decimal_precision_over_18_rejected() {
    let arrow_schema = Schema::new(vec![arrow_schema::Field::new(
        "dec",
        DataType::Decimal128(19, 2),
        true,
    )]);
    let err = RowSchema::from_arrow(&arrow_schema).unwrap_err();
    assert!(matches!(err, CodecError::UnsupportedSchema(_)));

    // Manual schema with precision > 18 rejected at codec creation.
    let schema = RowSchema {
        fields: vec![field(
            "dec",
            FieldType::Decimal {
                precision: 19,
                scale: 2,
            },
            true,
        )],
    };
    let err = FlinkRowCodec::new(schema).err().expect("must fail");
    assert!(matches!(err, CodecError::UnsupportedSchema(_)));
}

#[test]
fn unsupported_arrow_types_rejected() {
    for dt in [
        DataType::UInt8,
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        DataType::LargeUtf8,
        DataType::Decimal256(40, 2),
        DataType::Date64,
    ] {
        let arrow_schema = Schema::new(vec![arrow_schema::Field::new("x", dt, true)]);
        assert!(RowSchema::from_arrow(&arrow_schema).is_err());
    }
}

#[test]
fn roundtrip_arity_boundaries() {
    for arity in [0usize, 1, 55, 56, 57, 119, 120, 121] {
        let schema = RowSchema {
            fields: (0..arity)
                .map(|i| field(&format!("f{i}"), FieldType::Int, true))
                .collect(),
        };
        let columns: Vec<ArrayRef> = (0..arity)
            .map(|i| {
                Arc::new(Int32Array::from(
                    (0..5)
                        .map(|r| {
                            if (r + i) % 3 == 0 {
                                None
                            } else {
                                Some((i * 1000 + r) as i32)
                            }
                        })
                        .collect::<Vec<_>>(),
                )) as ArrayRef
            })
            .collect();
        let arrow_schema = Arc::new(schema.to_arrow());
        let batch = if arity == 0 {
            RecordBatch::try_new_with_options(
                arrow_schema,
                columns,
                &RecordBatchOptions::new().with_row_count(Some(5)),
            )
            .unwrap()
        } else {
            RecordBatch::try_new(arrow_schema, columns).unwrap()
        };
        assert_eq!(batch.num_rows(), 5);
        let decoded = roundtrip(schema, &batch);
        assert_eq!(decoded.num_rows(), 5);
        assert_eq!(batch, decoded, "arity {arity} round-trip");

        // Zero-arity rows must still emit the rounded null word: fixed part
        // size for arity 0 is exactly one 8-byte word.
        if arity == 0 {
            let codec = FlinkRowCodec::new(RowSchema { fields: vec![] }).unwrap();
            let mut page = vec![0u8; 4096];
            codec.encode_batch(&batch, &mut page).unwrap();
            // Row 0 payload: 8 bytes, all zero (RowKind INSERT + no fields).
            let payload = &page[48..56];
            assert_eq!(payload, &[0u8; 8]);
        }
    }
}

#[test]
fn page_full_and_row_too_large() {
    // One string field; 100-byte values => row = fixed(16) + align8(100)=104
    // => 120 payload bytes, record = 8 + 120 = 128 bytes.
    let schema = RowSchema {
        fields: vec![field("s", FieldType::String, true)],
    };
    let s = "y".repeat(100);
    let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![
        Some(s.as_str()),
        Some(s.as_str()),
        Some(s.as_str()),
    ]))];
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    let codec = FlinkRowCodec::new(schema).unwrap();

    // Page fits exactly two rows: 40 + 2*128 = 296.
    let mut page = vec![0u8; 296];
    let n = codec.encode_batch(&batch, &mut page).unwrap();
    assert_eq!(n, 2);
    let decoded = codec.decode_page(&page[..296]).unwrap();
    assert_eq!(decoded, batch.slice(0, 2));

    // Resume with the remaining row.
    let rest = batch.slice(2, 1);
    let n = codec.encode_batch(&rest, &mut page).unwrap();
    assert_eq!(n, 1);
    let decoded = codec.decode_page(&page[..296]).unwrap();
    assert_eq!(decoded, rest);

    // Page too small for even one row: 40 + 128 = 168 needed.
    let mut tiny = vec![0u8; 167];
    let err = codec.encode_batch(&batch, &mut tiny).unwrap_err();
    match err {
        CodecError::RowTooLarge { size, capacity } => {
            assert_eq!(size, 168);
            assert_eq!(capacity, 167);
        }
        other => panic!("expected RowTooLarge, got {other:?}"),
    }

    // Empty batch on a full-size page commits a valid empty page.
    let empty = batch.slice(0, 0);
    let n = codec.encode_batch(&empty, &mut page).unwrap();
    assert_eq!(n, 0);
    let decoded = codec.decode_page(&page[..296]).unwrap();
    assert_eq!(decoded.num_rows(), 0);
}

/// Hand-computed golden bytes, derived from the Flink sources
/// (`BinaryRowWriter`, `AbstractBinaryWriter.writeBytesToFixLenPart`,
/// `BinarySegmentUtils.bitSet`), not from this codec.
///
/// Schema: [Int nullable, String nullable] (arity 2)
///   nullBitmapBytes = ((2 + 63 + 8) / 64) * 8 = 8
///   fixedPartBytes  = 8 + 2 * 8 = 24
/// Row 0: int = 0x01020304, string "abcdefg" (7 bytes, inline)
/// Row 1: int = null, string "abcdefghi" (9 bytes, external at offset 24)
#[test]
fn golden_row_bytes() {
    let schema = RowSchema {
        fields: vec![
            field("i", FieldType::Int, true),
            field("s", FieldType::String, true),
        ],
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(0x01020304), None])),
        Arc::new(StringArray::from(vec![Some("abcdefg"), Some("abcdefghi")])),
    ];
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    let codec = FlinkRowCodec::new(schema).unwrap();
    let mut page = vec![0u8; 4096];
    let n = codec.encode_batch(&batch, &mut page).unwrap();
    assert_eq!(n, 2);

    // Row 0: 24-byte payload, record 8 + 24 = 32 bytes, at page offset 40.
    let mut row0 = [0u8; 24];
    // bytes 0..8: null bitmap + RowKind, all zero.
    // int slot at offset 8: LE i32.
    row0[8..12].copy_from_slice(&0x01020304i32.to_le_bytes());
    // inline string slot at offset 16: payload in low bytes, 0x80|7 marker
    // in the most significant byte (slot offset 7).
    row0[16..23].copy_from_slice(b"abcdefg");
    row0[23] = 0x80 | 7;
    assert_eq!(&page[40..44], &24u32.to_le_bytes()); // payload size
    assert_eq!(&page[44..48], &0u32.to_le_bytes()); // row flags
    assert_eq!(&page[48..72], &row0[..]);

    // Row 1: payload 24 + align8(9) = 40 bytes, record 48 bytes, at page
    // offset 40 + 32 = 72.
    let mut row1 = [0u8; 40];
    row1[1] = 0x01; // null bit for field 0 = bit (0 + 8): byte 1, mask 1<<0
                    // slot 0 (offset 8) stays zero.
                    // external string slot at offset 16: (offset << 32) | len = (24 << 32) | 9
    row1[16..24].copy_from_slice(&((24u64 << 32) | 9u64).to_le_bytes());
    row1[24..33].copy_from_slice(b"abcdefghi"); // payload, then zero padding
    assert_eq!(&page[72..76], &40u32.to_le_bytes());
    assert_eq!(&page[76..80], &0u32.to_le_bytes());
    assert_eq!(&page[80..120], &row1[..]);

    // used bytes = 40 + 32 + 48 = 120.
    assert_eq!(&page[16..20], &120u32.to_le_bytes());
    assert_eq!(&page[12..16], &2u32.to_le_bytes()); // row count
    assert_eq!(&page[0..4], &0x31505246u32.to_le_bytes()); // "FRP1"
}

fn valid_page(codec: &FlinkRowCodec, batch: &RecordBatch, capacity: usize) -> Vec<u8> {
    let mut page = vec![0u8; capacity];
    codec.encode_batch(batch, &mut page).unwrap();
    page
}

fn two_int_rows() -> (RowSchema, RecordBatch) {
    let schema = RowSchema {
        fields: vec![
            field("a", FieldType::Int, true),
            field("s", FieldType::String, true),
        ],
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
        Arc::new(StringArray::from(vec![Some("x"), Some("abcdefghij")])),
    ];
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    (schema, batch)
}

#[test]
fn decoder_rejects_corrupt_pages() {
    let (schema, batch) = two_int_rows();
    let codec = FlinkRowCodec::new(schema.clone()).unwrap();
    let page = valid_page(&codec, &batch, 4096);
    // sanity
    codec.decode_page(&page).unwrap();

    // Bad magic.
    let mut p = page.clone();
    p[0] ^= 0xff;
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Wrong fingerprint: different schema, same page.
    let other = FlinkRowCodec::new(RowSchema {
        fields: vec![field("a", FieldType::BigInt, true)],
    })
    .unwrap();
    assert!(matches!(
        other.decode_page(&page),
        Err(CodecError::FingerprintMismatch { .. })
    ));

    // Truncated page.
    assert!(matches!(
        codec.decode_page(&page[..30]),
        Err(CodecError::InvalidPage(_))
    ));

    // Non-zero page flags.
    let mut p = page.clone();
    p[8] = 1;
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Non-zero reserved.
    let mut p = page.clone();
    p[36] = 1;
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Non-zero row flags (first record at offset 40, flags at +4).
    let mut p = page.clone();
    p[44] = 1;
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Row length < fixed part (fixed part = 24 for this schema).
    let mut p = page.clone();
    p[40..44].copy_from_slice(&23u32.to_le_bytes());
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Non-INSERT RowKind.
    let mut p = page.clone();
    p[48] = 1;
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidRow { .. })
    ));

    // usedBytes > capacity.
    let mut p = page.clone();
    p[20..24].copy_from_slice(&8u32.to_le_bytes()); // capacity = 8
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // Row count larger than parsed records.
    let mut p = page.clone();
    p[12..16].copy_from_slice(&3u32.to_le_bytes());
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidPage(_))
    ));

    // External string reference out of bounds: row 1 string slot. Row 1
    // starts at 40 + record0 size. Record0: payload 24 (fixed, inline "x"),
    // record = 32. Row 1 payload starts at 40 + 32 + 8 = 80; string slot at
    // 80 + 16 = 96.
    let mut p = page.clone();
    let bad = ((100000u64) << 32) | 100u64;
    p[96..104].copy_from_slice(&bad.to_le_bytes());
    assert!(matches!(
        codec.decode_page(&p),
        Err(CodecError::InvalidRow { .. })
    ));

    // Required field with a physical null bit: fail closed. Encode with the
    // strict codec itself so the fingerprint matches, then set the bit.
    let strict = FlinkRowCodec::new(RowSchema {
        fields: vec![
            field("a", FieldType::Int, false),
            field("s", FieldType::String, true),
        ],
    })
    .unwrap();
    let mut p = vec![0u8; 4096];
    strict.encode_batch(&batch, &mut p).unwrap();
    p[48 + 1] = 0x01; // null bit for field 0 in row 0
    assert!(matches!(
        strict.decode_page(&p),
        Err(CodecError::InvalidRow { .. })
    ));
}

#[test]
fn fingerprint_is_stable_and_order_sensitive() {
    let a = RowSchema {
        fields: vec![
            field("x", FieldType::Int, true),
            field("y", FieldType::String, false),
        ],
    };
    let b = RowSchema {
        fields: vec![
            field("y", FieldType::String, false),
            field("x", FieldType::Int, true),
        ],
    };
    assert_eq!(a.fingerprint(), a.fingerprint());
    assert_ne!(a.fingerprint(), b.fingerprint());

    let c = RowSchema {
        fields: vec![
            field("x", FieldType::Int, false), // nullability differs
            field("y", FieldType::String, false),
        ],
    };
    assert_ne!(a.fingerprint(), c.fingerprint());

    // Field names do not affect the fingerprint (layout is what matters).
    let d = RowSchema {
        fields: vec![
            field("p", FieldType::Int, true),
            field("q", FieldType::String, false),
        ],
    };
    assert_eq!(a.fingerprint(), d.fingerprint());
}

#[test]
fn arrow_schema_roundtrip() {
    let (schema, _) = all_types_batch();
    let arrow = schema.to_arrow();
    let back = RowSchema::from_arrow(&arrow).unwrap();
    assert_eq!(schema.fields.len(), back.fields.len());
    for (a, b) in schema.fields.iter().zip(back.fields.iter()) {
        assert_eq!(a.name, b.name);
        assert_eq!(a.ty, b.ty);
        assert_eq!(a.nullable, b.nullable);
    }
    assert_eq!(schema.fingerprint(), back.fingerprint());
}

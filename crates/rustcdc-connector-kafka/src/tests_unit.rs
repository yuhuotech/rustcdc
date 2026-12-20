use crate::codec::{decode_kafka_message, encode_kafka_message, KafkaMessageFormat};
use crate::config::{
    classify_kafka_error, format_host_port, is_loopback_host, is_retryable_produce_error,
    parse_host_port_entry, parse_kafka_acks, KafkaErrorClass,
};
use crate::connection::{
    compute_scram_proof_sha256, compute_scram_proof_sha512, pbkdf2_hmac_sha256,
    validate_scram_iter_count, verify_scram_server_final,
};
use crate::connector::{infer_col_type, KafkaConnector};
use crate::protocol::{
    build_fetch_v4_body, crc32c, decode_record_batches, decode_record_batches_ex,
    decompress_kafka_lz4, decompress_kafka_snappy, decompress_kafka_zstd, encode_record_batch_v2,
    negotiate_api_versions, parse_fetch_v4_response, parse_list_offsets_v1_response,
    parse_metadata_response_v1, parse_produce_v3_response, write_kafka_nullable_string,
    write_kafka_string, xxh32, AbortedTransaction, BrokerEndpoint, ClusterMetadata,
    KafkaProtocolError, PartitionMeta, TopicMeta,
};
use crate::sink::split_record_batches_by_size;
use crate::source::compute_fetch_wait_ms;
use anyhow::anyhow;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use bytes::{BufMut, BytesMut};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, RowRecord,
};

#[test]
fn crc32c_and_record_batch_v2_roundtrip_and_codecs() {
    // Official Castagnoli CRC-32C check value for ASCII "123456789"
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);

    let batch = encode_record_batch_v2(
        &[
            (Some(b"k1".to_vec()), br#"{"id":1,"name":"alice"}"#.to_vec()),
            (None, br#"{"id":2,"name":"bob"}"#.to_vec()),
        ],
        1_700_000_000_000,
    );
    let decoded = decode_record_batches(&batch).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].offset, 0);
    assert_eq!(decoded[0].key.as_deref(), Some(&b"k1"[..]));
    assert_eq!(decoded[1].offset, 1);

    // Debezium envelope decode
    let deb = br#"{"op":"u","ts_ms":1700000001000,"before":{"id":1,"v":"old"},"after":{"id":1,"v":"new"}}"#;
    let evs = decode_kafka_message(KafkaMessageFormat::Debezium, "_default", "orders", deb, 0)
        .unwrap();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].op, DmlOp::Update);
    assert_eq!(evs[0].row.get("v"), Some(&CellValue::String("new".into())));
    assert_eq!(
        evs[0].before_row.as_ref().unwrap().get("v"),
        Some(&CellValue::String("old".into()))
    );

    // Canal envelope decode
    let canal = br#"{"type":"INSERT","es":1700000002000,"data":[{"id":10,"amt":99},{"id":11,"amt":88}]}"#;
    let cevs = decode_kafka_message(KafkaMessageFormat::Canal, "_default", "orders", canal, 0)
        .unwrap();
    assert_eq!(cevs.len(), 2);
    assert_eq!(cevs[1].row.get("id"), Some(&CellValue::Int(11)));
}

#[test]
fn kafka_security_params_distinguish_ssl_and_sasl_ssl() {
    let base_ds = |proto: Option<&str>, user: &str| DataSourceSpec {
        id: 1,
        name: "k".into(),
        engine_type: EngineType::Kafka,
        protocol: proto.map(str::to_string),
        host: "127.0.0.1".into(),
        port: 9093,
        http_port: None,
        username: user.into(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();

    // Pure SSL must enable TLS WITHOUT SASL
    let ssl_conn = KafkaConnector::new(&base_ds(Some("ssl"), ""), &adv).unwrap();
    assert_eq!(ssl_conn.security_params(), (true, None));

    // SASL_SSL must enable both TLS and SASL
    let sasl_ssl_conn = KafkaConnector::new(&base_ds(Some("sasl_ssl"), "u1"), &adv).unwrap();
    assert_eq!(sasl_ssl_conn.security_params(), (true, Some("PLAIN".into())));

    // PLAINTEXT without user -> neither TLS nor SASL
    let plain_conn = KafkaConnector::new(&base_ds(Some("plaintext"), ""), &adv).unwrap();
    assert_eq!(plain_conn.security_params(), (false, None));
}

fn recompute_batch_v2_crc(batch: &mut [u8]) {
    let crc = crc32c(&batch[12 + 9..]);
    batch[12 + 5..12 + 9].copy_from_slice(&crc.to_be_bytes());
}

#[test]
fn kafka_control_batch_aborted_tx_unsupported_codec_and_truncated_frames() {
    // 1. Control batch (attributes & 0x20 != 0) is skipped while advancing next_offset
    let mut ctrl = encode_record_batch_v2(&[(Some(b"\x00\x00\x00\x01".to_vec()), vec![])], 1000);
    // Set base_offset = 50, attributes = 0x30 (transactional | control), producer_id = 9
    ctrl[0..8].copy_from_slice(&50i64.to_be_bytes());
    ctrl[12 + 9..12 + 11].copy_from_slice(&0x30i16.to_be_bytes());
    ctrl[12 + 31..12 + 39].copy_from_slice(&9i64.to_be_bytes());
    recompute_batch_v2_crc(&mut ctrl);
    let dec = decode_record_batches_ex(&ctrl, &[]).unwrap();
    assert!(dec.records.is_empty());
    assert_eq!(dec.next_offset, Some(51));

    // 2. Aborted transactional batch is filtered under READ_COMMITTED and advances next_offset
    let mut aborted_batch =
        encode_record_batch_v2(&[(Some(b"k".to_vec()), br#"{"x":1}"#.to_vec())], 1000);
    aborted_batch[0..8].copy_from_slice(&100i64.to_be_bytes());
    aborted_batch[12 + 9..12 + 11].copy_from_slice(&0x10i16.to_be_bytes()); // transactional
    aborted_batch[12 + 31..12 + 39].copy_from_slice(&77i64.to_be_bytes()); // producer_id=77
    recompute_batch_v2_crc(&mut aborted_batch);
    let dec_ab = decode_record_batches_ex(
        &aborted_batch,
        &[AbortedTransaction {
            producer_id: 77,
            first_offset: 100,
        }],
    )
    .unwrap();
    assert!(dec_ab.records.is_empty());
    assert_eq!(dec_ab.next_offset, Some(101));

    // 3. Unsupported compression codec (e.g. id=5) returns FATAL_POLICY_ERROR
    let mut bad_codec_batch = encode_record_batch_v2(&[(None, b"abc".to_vec())], 1000);
    bad_codec_batch[12 + 9..12 + 11].copy_from_slice(&5i16.to_be_bytes());
    recompute_batch_v2_crc(&mut bad_codec_batch);
    let err = decode_record_batches_ex(&bad_codec_batch, &[]).unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));
    assert_eq!(classify_kafka_error(&err), KafkaErrorClass::Fatal);

    // 4. Truncated/corrupted responses return Err cleanly without panicking
    assert!(parse_metadata_response_v1(&[0, 0, 0, 5, 1, 2]).is_err());
    assert!(parse_list_offsets_v1_response(&[0, 0, 0, 1]).is_err());
    assert!(parse_fetch_v4_response(&[0, 0, 0, 0, 0, 0, 0, 1, 0, 3]).is_err());
    assert!(parse_produce_v3_response(&[0, 0]).is_err());

    // 5. Fetch v4 body sets isolation_level = 1 (READ_COMMITTED)
    let fetch_body = build_fetch_v4_body("orders", 0, 0, 500, 1024);
    // [replica_id:4][max_wait:4][min_bytes:4][max_bytes:4][isolation_level:1] -> offset 16
    assert_eq!(fetch_body[16], 1);
}

#[test]
fn kafka_canal_encode_null_safe_keys_partition_sort_and_batch_split() {
    // Canal encoding emits standard envelope preserving DELETE
    let row = RowRecord {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::Int(1), CellValue::Null],
    };
    let row2 = RowRecord {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::Null, CellValue::Int(1)],
    };
    let key_cols = vec!["a".into(), "b".into()];
    let (k1, payload1) =
        encode_kafka_message(KafkaMessageFormat::Canal, DmlOp::Delete, &row, &key_cols, "orders")
            .unwrap();
    let (k2, _) =
        encode_kafka_message(KafkaMessageFormat::Canal, DmlOp::Insert, &row2, &key_cols, "orders")
            .unwrap();
    assert_ne!(k1, k2, "(1, NULL) and (NULL, 1) keys must not collide");

    let decoded =
        decode_kafka_message(KafkaMessageFormat::Canal, "_default", "orders", &payload1, 0)
            .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].op, DmlOp::Delete);
    assert_eq!(decoded[0].row.get("a"), Some(&CellValue::Int(1)));

    // Metadata parser sorts partitions ascending by partition_id
    let mut raw_meta = BytesMut::new();
    raw_meta.put_i32(0); // 0 brokers
    raw_meta.put_i32(0); // controller
    raw_meta.put_i32(1); // 1 topic
    raw_meta.put_i16(0); // err
    write_kafka_string(&mut raw_meta, "t");
    raw_meta.put_i8(0); // is_internal
    raw_meta.put_i32(3); // 3 partitions out of order: 2, 0, 1
    for pid in [2i32, 0, 1] {
        raw_meta.put_i16(0);
        raw_meta.put_i32(pid);
        raw_meta.put_i32(0);
        raw_meta.put_i32(0);
        raw_meta.put_i32(0);
    }
    let parsed_meta = parse_metadata_response_v1(&raw_meta).unwrap();
    let pids: Vec<i32> = parsed_meta.topics[0]
        .partitions
        .iter()
        .map(|p| p.partition_id)
        .collect();
    assert_eq!(pids, vec![0, 1, 2]);

    // Batch splitting by size
    let big_recs: Vec<(Option<Vec<u8>>, Vec<u8>)> = (0..10)
        .map(|_| (Some(b"k".to_vec()), vec![b'x'; 500]))
        .collect();
    let chunks = split_record_batches_by_size(&big_recs, 1500);
    assert!(chunks.len() >= 4);
    assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), 10);

    // ApiVersions negotiation supports Kafka 4.0+ (Metadata min=4)
    let mut ranges = std::collections::HashMap::new();
    ranges.insert(3, (4, 12)); // Kafka 4.0 dropped Metadata v0..v3
    ranges.insert(2, (1, 9));
    ranges.insert(1, (4, 17));
    ranges.insert(0, (3, 11));
    let neg = negotiate_api_versions(&ranges);
    assert_eq!(neg.metadata, 7);
    assert_eq!(neg.list_offsets, 2);
    assert_eq!(neg.fetch, 5);
    assert_eq!(neg.produce, 7);
}

#[test]
fn kafka_rejects_snappy_bomb_corrupt_record_batch_and_compressed_legacy_v0_v1() {
    // 1. Raw Snappy bomb declaring >64MB decompressed length must be rejected BEFORE allocation
    // Snappy varint for 128MB (0x0800_0000): 0x80, 0x80, 0x80, 0x40
    let raw_bomb = [0x80u8, 0x80, 0x80, 0x40, 0x00];
    let err = decompress_kafka_snappy(&raw_bomb).unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

    // Xerial Snappy bomb declaring >64MB
    let mut xerial_bomb = Vec::new();
    xerial_bomb.extend_from_slice(b"\x82SNAPPY\x00");
    xerial_bomb.extend_from_slice(&1u32.to_be_bytes());
    xerial_bomb.extend_from_slice(&1u32.to_be_bytes());
    xerial_bomb.extend_from_slice(&(raw_bomb.len() as u32).to_be_bytes());
    xerial_bomb.extend_from_slice(&raw_bomb);
    let xerr = decompress_kafka_snappy(&xerial_bomb).unwrap_err();
    assert!(xerr.to_string().contains("FATAL_POLICY_ERROR"));

    // 2. Corrupt RecordBatch v2 with truncated/out-of-bounds record length must return Err
    let mut corrupt = encode_record_batch_v2(&[(None, b"hello".to_vec())], 1000);
    // Corrupt the first record's varint length (byte 61) to a huge value exceeding remaining bytes
    corrupt[61] = 0xFE;
    corrupt[62] = 0x01;
    recompute_batch_v2_crc(&mut corrupt);
    assert!(decode_record_batches_ex(&corrupt, &[]).is_err());

    // 3. Compressed legacy MessageSet v1 (attributes & 0x07 != 0) must return FATAL_POLICY_ERROR
    let mut legacy = BytesMut::new();
    legacy.put_i64(0); // base_offset
    legacy.put_i32(22); // message_size
    legacy.put_i32(0); // crc
    legacy.put_i8(1); // magic = 1
    legacy.put_i8(1); // attrs = GZIP compressed
    legacy.put_i64(1000); // timestamp
    legacy.put_i32(-1); // null key
    legacy.put_i32(-1); // null value
    let lerr = decode_record_batches_ex(&legacy, &[]).unwrap_err();
    assert!(lerr.to_string().contains("FATAL_POLICY_ERROR"));
}

#[test]
fn kafka_scram_validation_and_multipartition_wait_bounds() {
    assert!(validate_scram_iter_count(4095).is_err());
    assert!(validate_scram_iter_count(1_000_001).is_err());
    assert_eq!(validate_scram_iter_count(4096).unwrap(), 4096);
    assert_eq!(validate_scram_iter_count(1_000_000).unwrap(), 1_000_000);

    let sig = b"server-sig-bytes";
    let good = format!("v={}", BASE64.encode(sig));
    assert!(verify_scram_server_final(&good, sig).is_ok());
    assert!(verify_scram_server_final("e=invalid-proof", sig).is_err());
    assert!(verify_scram_server_final("", sig).is_err());
    assert!(verify_scram_server_final("v=wrongsig", sig).is_err());

    // Multi-partition wait bounds: 64 idle partitions wait 0ms for first 63 and 20ms for last
    assert_eq!(compute_fetch_wait_ms(1, 0, false), 500);
    assert_eq!(compute_fetch_wait_ms(64, 0, false), 0);
    assert_eq!(compute_fetch_wait_ms(64, 62, false), 0);
    assert_eq!(compute_fetch_wait_ms(64, 63, false), 20);
    assert_eq!(compute_fetch_wait_ms(64, 63, true), 0);
}

#[test]
fn kafka_lz4_and_zstd_record_batch_decompression_and_bomb_caps_work() {
    // Verify XXH32 reference vector
    assert_eq!(xxh32(b"", 0), 0x02CC_5D05);
    assert_eq!(xxh32(b"abc", 0), 0x32D1_53FF);

    // 1. ZSTD (codec=4) RecordBatch v2 roundtrip
    let plain_batch = encode_record_batch_v2(
        &[
            (Some(b"zk1".to_vec()), br#"{"id":1,"codec":"zstd"}"#.to_vec()),
            (Some(b"zk2".to_vec()), br#"{"id":2,"codec":"zstd"}"#.to_vec()),
        ],
        1_700_000_000_000,
    );
    let records_body = &plain_batch[61..];
    let zstd_compressed = zstd::bulk::compress(records_body, 1).unwrap();
    let mut zstd_frame = plain_batch[12..61].to_vec();
    zstd_frame[9..11].copy_from_slice(&4i16.to_be_bytes()); // codec = 4 (ZSTD)
    zstd_frame.extend_from_slice(&zstd_compressed);
    let zstd_crc = crc32c(&zstd_frame[9..]);
    zstd_frame[5..9].copy_from_slice(&zstd_crc.to_be_bytes());
    let mut zstd_batch = Vec::with_capacity(12 + zstd_frame.len());
    zstd_batch.extend_from_slice(&10i64.to_be_bytes());
    zstd_batch.extend_from_slice(&(zstd_frame.len() as i32).to_be_bytes());
    zstd_batch.extend_from_slice(&zstd_frame);

    let zdec = decode_record_batches(&zstd_batch).unwrap();
    assert_eq!(zdec.len(), 2);
    assert_eq!(zdec[0].offset, 10);
    assert_eq!(zdec[1].value.as_deref(), Some(&br#"{"id":2,"codec":"zstd"}"#[..]));

    // ZSTD bomb (>64 MiB zeros compressed tightly) must fail with FATAL_POLICY_ERROR
    let zeros = vec![0u8; 65 * 1024 * 1024];
    let zstd_bomb = zstd::bulk::compress(&zeros, 1).unwrap();
    let zerr = decompress_kafka_zstd(&zstd_bomb).unwrap_err();
    assert!(zerr.to_string().contains("FATAL_POLICY_ERROR"));

    // 2. LZ4 Frame Format (codec=3): dependent blocks + RLE overlap + checksums + RecordBatch v2
    // Build a valid LZ4 frame containing `records_body` split into two blocks (block 1 uncompressed,
    // block 2 LZ4-compressed with a cross-block back-reference / literal).
    let mid = records_body.len() / 2;
    let part1 = &records_body[..mid];
    let part2 = &records_body[mid..];
    let mut lz4_payload = Vec::new();
    lz4_payload.extend_from_slice(&0x184D_2204u32.to_le_bytes());
    // FLG: version=01, B.Indep=0 (dependent), B.Checksum=1, C.Size=1, C.Checksum=1 => 0x5C
    let flg = 0x5Cu8;
    let bd = 0x40u8; // 64KB max block size
    let mut desc = vec![flg, bd];
    desc.extend_from_slice(&(records_body.len() as u64).to_le_bytes());
    let hc = ((xxh32(&desc, 0) >> 8) & 0xFF) as u8;
    lz4_payload.extend_from_slice(&desc);
    lz4_payload.push(hc);
    // Block 1: uncompressed
    lz4_payload.extend_from_slice(&((part1.len() as u32) | 0x8000_0000).to_le_bytes());
    lz4_payload.extend_from_slice(part1);
    lz4_payload.extend_from_slice(&xxh32(part1, 0).to_le_bytes());
    // Block 2: compressed literal-only sequence
    let mut blk2 = Vec::new();
    if part2.len() < 15 {
        blk2.push((part2.len() as u8) << 4);
    } else {
        blk2.push(0xF0);
        let mut rem = part2.len() - 15;
        while rem >= 255 {
            blk2.push(255);
            rem -= 255;
        }
        blk2.push(rem as u8);
    }
    blk2.extend_from_slice(part2);
    lz4_payload.extend_from_slice(&(blk2.len() as u32).to_le_bytes());
    lz4_payload.extend_from_slice(&blk2);
    lz4_payload.extend_from_slice(&xxh32(&blk2, 0).to_le_bytes());
    // EndMark + Content Checksum
    lz4_payload.extend_from_slice(&0u32.to_le_bytes());
    lz4_payload.extend_from_slice(&xxh32(records_body, 0).to_le_bytes());

    let mut lz4_frame = plain_batch[12..61].to_vec();
    lz4_frame[9..11].copy_from_slice(&3i16.to_be_bytes()); // codec = 3 (LZ4)
    lz4_frame.extend_from_slice(&lz4_payload);
    let lz4_crc = crc32c(&lz4_frame[9..]);
    lz4_frame[5..9].copy_from_slice(&lz4_crc.to_be_bytes());
    let mut lz4_batch = Vec::with_capacity(12 + lz4_frame.len());
    lz4_batch.extend_from_slice(&20i64.to_be_bytes());
    lz4_batch.extend_from_slice(&(lz4_frame.len() as i32).to_be_bytes());
    lz4_batch.extend_from_slice(&lz4_frame);

    let ldec = decode_record_batches(&lz4_batch).unwrap();
    assert_eq!(ldec.len(), 2);
    assert_eq!(ldec[0].offset, 20);
    assert_eq!(ldec[1].key.as_deref(), Some(&b"zk2"[..]));

    // Test LZ4 dependent cross-block back-reference + overlapping RLE match
    let mut rle_frame = Vec::new();
    rle_frame.extend_from_slice(&0x184D_2204u32.to_le_bytes());
    let d2 = [0x40u8, 0x40u8]; // version=01, dependent blocks, no checksums
    let hc2 = ((xxh32(&d2, 0) >> 8) & 0xFF) as u8;
    rle_frame.extend_from_slice(&d2);
    rle_frame.push(hc2);
    // Block 1: literal "AB" (2 bytes uncompressed)
    rle_frame.extend_from_slice(&(2u32 | 0x8000_0000).to_le_bytes());
    rle_frame.extend_from_slice(b"AB");
    // Block 2: 0 literals, match offset=2 (cross-block to "AB"), match_len=4+2=6 -> "ABABAB"
    let dep_blk = [0x02u8, 0x02, 0x00];
    rle_frame.extend_from_slice(&(dep_blk.len() as u32).to_le_bytes());
    rle_frame.extend_from_slice(&dep_blk);
    rle_frame.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(decompress_kafka_lz4(&rle_frame).unwrap(), b"ABABABAB");

    // LZ4 bomb declaring >64 MiB content size must fail BEFORE allocating
    let mut lz4_bomb = Vec::new();
    lz4_bomb.extend_from_slice(&0x184D_2204u32.to_le_bytes());
    let mut bomb_desc = vec![0x68u8, 0x40u8]; // B.Indep + C.Size
    bomb_desc.extend_from_slice(&(128u64 * 1024 * 1024).to_le_bytes());
    let bhc = ((xxh32(&bomb_desc, 0) >> 8) & 0xFF) as u8;
    lz4_bomb.extend_from_slice(&bomb_desc);
    lz4_bomb.push(bhc);
    let berr = decompress_kafka_lz4(&lz4_bomb).unwrap_err();
    assert!(berr.to_string().contains("FATAL_POLICY_ERROR"));
}

#[test]
fn kafka_p0_p1_metadata_leaderless_debezium_tombstone_json_delete_acks_corrupt_frame_ipv6() {
    // EXT-P0-8: Metadata preserves leaderless partitions (leader == -1, error_code == 5)
    let mut raw_meta = BytesMut::new();
    raw_meta.put_i32(1); // 1 broker
    raw_meta.put_i32(0);
    write_kafka_string(&mut raw_meta, "10.0.0.1");
    raw_meta.put_i32(9092);
    write_kafka_nullable_string(&mut raw_meta, None);
    raw_meta.put_i32(0); // controller
    raw_meta.put_i32(1); // 1 topic
    raw_meta.put_i16(0); // topic err
    write_kafka_string(&mut raw_meta, "orders");
    raw_meta.put_i8(0); // is_internal
    raw_meta.put_i32(2); // 2 partitions: p0 healthy, p1 leaderless
    // p0
    raw_meta.put_i16(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    // p1: error_code=5 (LEADER_NOT_AVAILABLE), leader=-1
    raw_meta.put_i16(5);
    raw_meta.put_i32(1);
    raw_meta.put_i32(-1);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    let parsed = parse_metadata_response_v1(&raw_meta).unwrap();
    assert_eq!(parsed.topics[0].partitions.len(), 2);
    assert!(parsed.topics[0].partitions[0].is_healthy());
    assert!(!parsed.topics[0].partitions[1].is_healthy());
    assert_eq!(parsed.topics[0].partitions[1].leader, -1);
    assert_eq!(parsed.topics[0].partitions[1].error_code, 5);

    // EXT-P0-9: Debezium schema-wrapped tombstone + op="t" + op="m" return Ok(vec![])
    let tomb = br#"{"schema":{"type":"struct"},"payload":null}"#;
    assert!(decode_kafka_message(KafkaMessageFormat::Debezium, "_default", "t", tomb, 0)
        .unwrap()
        .is_empty());
    let trunc = br#"{"op":"t","source":{"db":"d","table":"t"}}"#;
    assert!(decode_kafka_message(KafkaMessageFormat::Debezium, "_default", "t", trunc, 0)
        .unwrap()
        .is_empty());
    let msg_ev = br#"{"payload":{"op":"m","message":{"id":"1"}}}"#;
    assert!(decode_kafka_message(KafkaMessageFormat::Debezium, "_default", "t", msg_ev, 0)
        .unwrap()
        .is_empty());

    // CONN-P1-7: Json format preserves DELETE semantics and round-trips cleanly
    let row = RowRecord {
        columns: vec!["id".into(), "name".into()],
        values: vec![CellValue::Int(9), CellValue::String("x".into())],
    };
    let (_k, del_bytes) =
        encode_kafka_message(KafkaMessageFormat::Json, DmlOp::Delete, &row, &["id".into()], "t")
            .unwrap();
    let del_decoded =
        decode_kafka_message(KafkaMessageFormat::Json, "_default", "t", &del_bytes, 0).unwrap();
    assert_eq!(del_decoded.len(), 1);
    assert_eq!(del_decoded[0].op, DmlOp::Delete);
    assert_eq!(del_decoded[0].row.get("id"), Some(&CellValue::Int(9)));
    assert!(del_decoded[0].row.get("__op").is_none());

    // CONN-P1-7: acks accepts integer and string forms
    let mut ex = BTreeMap::new();
    assert_eq!(parse_kafka_acks(&ex).unwrap(), -1);
    ex.insert("acks".into(), serde_json::json!("all"));
    assert_eq!(parse_kafka_acks(&ex).unwrap(), -1);
    ex.insert("acks".into(), serde_json::json!("0"));
    assert_eq!(parse_kafka_acks(&ex).unwrap(), 0);
    ex.insert("acks".into(), serde_json::json!("1"));
    assert_eq!(parse_kafka_acks(&ex).unwrap(), 1);
    ex.insert("acks".into(), serde_json::json!(-1));
    assert_eq!(parse_kafka_acks(&ex).unwrap(), -1);
    ex.insert("acks".into(), serde_json::json!("invalid"));
    assert!(parse_kafka_acks(&ex).is_err());

    // CONN-P1-7: corrupt <14B non-v2 frame returns Err instead of silently skipping
    let mut short_frame = BytesMut::new();
    short_frame.put_i64(0); // base_offset
    short_frame.put_i32(8); // batch_len = 8 (< 14, magic != 2)
    short_frame.put_slice(&[0u8; 8]);
    assert!(decode_record_batches_ex(&short_frame, &[]).is_err());

    // CONN-P1-7: IPv6 bracketing & resolve_leader_addr fallback to bootstrap_servers
    assert_eq!(format_host_port("::1", 9092), "[::1]:9092");
    assert_eq!(format_host_port("[::1]", 9092), "[::1]:9092");
    assert_eq!(format_host_port("10.0.0.1", 9092), "10.0.0.1:9092");

    let mut bs_extra = BTreeMap::new();
    bs_extra.insert(
        "bootstrap_servers".into(),
        serde_json::json!("10.1.2.3:9092, [2001:db8::1]:9093"),
    );
    let ds = DataSourceSpec {
        id: 50,
        name: "k_bs".into(),
        engine_type: EngineType::Kafka,
        protocol: None,
        host: String::new(),
        port: 9092,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: bs_extra,
    };
    let conn = KafkaConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let meta = ClusterMetadata {
        brokers: vec![BrokerEndpoint {
            node_id: 0,
            host: "127.0.0.1".into(),
            port: 9092,
        }],
        topics: vec![TopicMeta {
            name: "t".into(),
            is_internal: false,
            error_code: 0,
            partitions: vec![PartitionMeta {
                partition_id: 0,
                leader: 0,
                error_code: 0,
            }],
        }],
    };
    // Loopback broker host rewrites to remote bootstrap host even when ds.host is empty
    assert_eq!(conn.resolve_leader_addr(&meta, 0), ("10.1.2.3".to_string(), 9092));
    // Unknown leader falls back to bootstrap_servers instead of empty ds.host
    assert_eq!(conn.resolve_leader_addr(&meta, 99), ("10.1.2.3".to_string(), 9092));
}

#[test]
fn kafka_host_port_loopback_acks_and_error_classification_helpers() {
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host(" 127.0.0.1 "));
    assert!(is_loopback_host("::1"));
    assert!(is_loopback_host("[::1]"));
    assert!(is_loopback_host("localhost"));
    assert!(is_loopback_host("LOCALHOST"));
    assert!(!is_loopback_host("10.0.0.1"));
    assert!(!is_loopback_host("2001:db8::1"));

    assert_eq!(parse_host_port_entry("", 9092), None);
    assert_eq!(parse_host_port_entry("   ", 9092), None);
    assert_eq!(parse_host_port_entry("[]:9092", 9092), None);
    assert_eq!(parse_host_port_entry(":9092", 9092), None);
    assert_eq!(
        parse_host_port_entry("[2001:db8::1]:9093", 9092),
        Some(("2001:db8::1".into(), 9093))
    );
    assert_eq!(
        parse_host_port_entry("[::1]", 9092),
        Some(("::1".into(), 9092))
    );
    assert_eq!(
        parse_host_port_entry("2001:db8::1", 9092),
        Some(("2001:db8::1".into(), 9092))
    );
    assert_eq!(
        parse_host_port_entry("broker1:9094", 9092),
        Some(("broker1".into(), 9094))
    );
    assert_eq!(
        parse_host_port_entry("broker1:badport", 9092),
        Some(("broker1".into(), 9092))
    );
    assert_eq!(
        parse_host_port_entry("broker1", 9092),
        Some(("broker1".into(), 9092))
    );

    let mut ex = BTreeMap::new();
    ex.insert("acks".into(), serde_json::json!("   "));
    assert_eq!(parse_kafka_acks(&ex).unwrap(), -1);
    ex.insert("acks".into(), serde_json::json!(2));
    assert!(parse_kafka_acks(&ex)
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));
    ex.insert("acks".into(), serde_json::json!(true));
    assert!(parse_kafka_acks(&ex)
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));

    let oor: anyhow::Error = KafkaProtocolError::new("Fetch", 1, None).into();
    assert_eq!(classify_kafka_error(&oor), KafkaErrorClass::OffsetOutOfRange);
    for code in [17, 29, 31, 58, 76] {
        let e: anyhow::Error = KafkaProtocolError::new("Auth", code, None).into();
        assert_eq!(classify_kafka_error(&e), KafkaErrorClass::Fatal);
    }
    let not_leader: anyhow::Error = KafkaProtocolError::new("Fetch", 6, None).into();
    assert_eq!(
        classify_kafka_error(&not_leader),
        KafkaErrorClass::RetryableLeaderOrNetwork
    );
    assert_eq!(
        classify_kafka_error(&anyhow!("connection reset")),
        KafkaErrorClass::RetryableLeaderOrNetwork
    );

    for code in [3, 5, 6, 7] {
        let e: anyhow::Error = KafkaProtocolError::new("Produce", code, None).into();
        assert!(is_retryable_produce_error(&e));
    }
    let auth_err: anyhow::Error = KafkaProtocolError::new("Produce", 29, None).into();
    assert!(!is_retryable_produce_error(&auth_err));
    assert!(!is_retryable_produce_error(&anyhow!("FATAL_POLICY_ERROR: bad")));
    assert!(is_retryable_produce_error(&anyhow!("broken pipe")));
}

#[test]
fn kafka_scram_crypto_infer_col_type_and_batch_split_edge_cases() {
    // RFC 6070 PBKDF2-HMAC-SHA256 known vector: password="password", salt="salt", c=1
    let dk256 = pbkdf2_hmac_sha256(b"password", b"salt", 1);
    assert_eq!(
        dk256,
        [
            0x12, 0x0f, 0xb6, 0xcf, 0xfc, 0xf8, 0xb3, 0x2c, 0x43, 0xe7, 0x22, 0x52, 0x56, 0xc4,
            0xf8, 0x37, 0xa8, 0x65, 0x48, 0xc9, 0x2c, 0xcc, 0x35, 0x48, 0x08, 0x05, 0x98, 0x7c,
            0xb7, 0x0b, 0xe1, 0x7b,
        ]
    );

    // SCRAM-SHA-256 and SCRAM-SHA-512 proof algebraic verification & server_sig validation
    let auth_msg = b"n=user,r=fyko+d2lbbFgONRv9qkxdawL,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096,c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j";
    let (proof256, sig256) = compute_scram_proof_sha256(b"pencil", b"salt1234", 4096, auth_msg);
    assert_eq!(proof256.len(), 32);
    assert_eq!(sig256.len(), 32);
    let salted256 = pbkdf2_hmac_sha256(b"pencil", b"salt1234", 4096);
    let mut ck256 = <Hmac<Sha256> as Mac>::new_from_slice(&salted256).unwrap();
    ck256.update(b"Client Key");
    let client_key256: [u8; 32] = ck256.finalize().into_bytes().into();
    let stored_key256: [u8; 32] = Sha256::digest(client_key256).into();
    let mut cs256 = <Hmac<Sha256> as Mac>::new_from_slice(&stored_key256).unwrap();
    cs256.update(auth_msg);
    let client_sig256: [u8; 32] = cs256.finalize().into_bytes().into();
    let recovered256: Vec<u8> = proof256
        .iter()
        .zip(client_sig256.iter())
        .map(|(a, b)| a ^ b)
        .collect();
    assert_eq!(recovered256.as_slice(), &client_key256);
    assert!(verify_scram_server_final(&format!("v={}", BASE64.encode(&sig256)), &sig256).is_ok());

    let (proof512, sig512) = compute_scram_proof_sha512(b"pencil", b"salt1234", 4096, auth_msg);
    assert_eq!(proof512.len(), 64);
    assert_eq!(sig512.len(), 64);
    assert!(verify_scram_server_final(&format!("v={}", BASE64.encode(&sig512)), &sig512).is_ok());

    // infer_col_type covers all CellValue variants
    assert_eq!(infer_col_type(&CellValue::Bool(true)), "boolean");
    assert_eq!(infer_col_type(&CellValue::Int(1)), "bigint");
    assert_eq!(infer_col_type(&CellValue::UInt(1)), "bigint");
    assert_eq!(infer_col_type(&CellValue::Float(1.5)), "double");
    assert_eq!(infer_col_type(&CellValue::Decimal("1.23".into())), "decimal");
    assert_eq!(infer_col_type(&CellValue::Bytes(vec![1, 2])), "binary");
    assert_eq!(infer_col_type(&CellValue::Json("{}".into())), "json");
    assert_eq!(infer_col_type(&CellValue::Map(BTreeMap::new())), "json");
    assert_eq!(infer_col_type(&CellValue::Array(vec![])), "array");
    assert_eq!(infer_col_type(&CellValue::String("x".into())), "string");
    assert_eq!(infer_col_type(&CellValue::Null), "string");

    // split_record_batches_by_size edge cases: empty & single oversized record
    assert!(split_record_batches_by_size(&[], 1024).is_empty());
    let oversized = vec![(Some(b"k".to_vec()), vec![b'a'; 5000])];
    let chunks = split_record_batches_by_size(&oversized, 1024);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].len(), 1);
}

#[test]
fn kafka_record_batch_v2_verifies_crc32c_and_handles_log_append_time() {
    // K-5: Mutating payload without updating CRC32C MUST return Err
    let mut bad_crc = encode_record_batch_v2(&[(None, b"hello".to_vec())], 1_700_000_000_000);
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0xFF;
    let err = decode_record_batches_ex(&bad_crc, &[]).unwrap_err();
    assert!(
        err.to_string().contains("CRC32C mismatch"),
        "expected CRC32C mismatch error, got: {}",
        err
    );

    // K-7: LogAppendTime (attributes bit 0x08) uses max_ts instead of first_ts + ts_delta
    let mut log_append_batch =
        encode_record_batch_v2(&[(None, b"v1".to_vec()), (None, b"v2".to_vec())], 1_000);
    // Set attributes = 0x08 (LogAppendTime) and max_ts = 9_999
    log_append_batch[12 + 9..12 + 11].copy_from_slice(&0x08i16.to_be_bytes());
    log_append_batch[12 + 23..12 + 31].copy_from_slice(&9_999i64.to_be_bytes());
    recompute_batch_v2_crc(&mut log_append_batch);
    let dec_log_append = decode_record_batches(&log_append_batch).unwrap();
    assert_eq!(dec_log_append.len(), 2);
    assert_eq!(dec_log_append[0].timestamp_ms, 9_999);
    assert_eq!(dec_log_append[1].timestamp_ms, 9_999);

    // CreateTime (attributes bit 0x08 == 0) still uses first_ts + ts_delta
    let mut create_time_batch = encode_record_batch_v2(&[(None, b"v1".to_vec())], 1_000);
    create_time_batch[12 + 23..12 + 31].copy_from_slice(&9_999i64.to_be_bytes());
    recompute_batch_v2_crc(&mut create_time_batch);
    let dec_create = decode_record_batches(&create_time_batch).unwrap();
    assert_eq!(dec_create.len(), 1);
    assert_eq!(dec_create[0].timestamp_ms, 1_000);
}

#[test]
fn kafka_config_aliases_sasl_creds_and_explicit_plaintext_protocol_work() {
    assert_eq!(KafkaMessageFormat::from_opt(Some("debezium_json")), KafkaMessageFormat::Debezium);
    assert_eq!(KafkaMessageFormat::from_opt(Some("canal_json")), KafkaMessageFormat::Canal);

    let mut extra = BTreeMap::new();
    extra.insert("brokers".into(), serde_json::json!("k1:9092,k2:9093"));
    extra.insert("codec".into(), serde_json::json!("debezium_json"));
    extra.insert("security_protocol".into(), serde_json::json!("SASL_PLAINTEXT"));
    extra.insert("sasl_mechanism".into(), serde_json::json!("SCRAM-SHA-256"));
    extra.insert("sasl_username".into(), serde_json::json!("alice"));
    extra.insert("sasl_password".into(), serde_json::json!("secret"));
    let ds = DataSourceSpec {
        id: 88,
        name: "kafka_cfg".into(),
        engine_type: EngineType::Kafka,
        host: String::new(),
        port: 9092,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        protocol: None,
        verify_ssl: true, // Explicit SASL_PLAINTEXT MUST NOT be forced to TLS!
        extra_config: extra,
    };
    let conn = KafkaConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(conn.format, KafkaMessageFormat::Debezium);
    assert_eq!(
        conn.bootstrap_brokers(),
        vec![("k1".to_string(), 9092), ("k2".to_string(), 9093)]
    );
    assert_eq!(conn.effective_sasl_credentials(), ("alice", "secret"));
    assert_eq!(conn.security_params(), (false, Some("SCRAM-SHA-256".to_string())));
}

#[test]
fn review2_kafka_topic_error_timeout_canal_and_crc32c() {
    // 1. Metadata response with non-auth topic error_code (e.g. 5=LEADER_NOT_AVAILABLE)
    let mut raw_meta = BytesMut::new();
    raw_meta.put_i32(1);
    raw_meta.put_i32(0);
    write_kafka_string(&mut raw_meta, "127.0.0.1");
    raw_meta.put_i32(9092);
    write_kafka_nullable_string(&mut raw_meta, None);
    raw_meta.put_i32(0);
    raw_meta.put_i32(2);
    raw_meta.put_i16(0);
    write_kafka_string(&mut raw_meta, "orders");
    raw_meta.put_i8(0);
    raw_meta.put_i32(1);
    raw_meta.put_i16(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    raw_meta.put_i32(0);
    raw_meta.put_i16(5);
    write_kafka_string(&mut raw_meta, "payments");
    raw_meta.put_i8(0);
    raw_meta.put_i32(0);
    let parsed = parse_metadata_response_v1(&raw_meta).unwrap();
    assert_eq!(parsed.topics.len(), 2);
    assert!(parsed.topics[0].is_healthy());
    assert_eq!(parsed.topics[1].name, "payments");
    assert_eq!(parsed.topics[1].error_code, 5);
    assert!(!parsed.topics[1].is_healthy());

    // 2. Separate connect_timeout vs bounded rpc_timeout
    let ds_to = DataSourceSpec {
        id: 80,
        name: "k_timeout".into(),
        engine_type: EngineType::Kafka,
        protocol: Some("plaintext".into()),
        host: "127.0.0.1".into(),
        port: 9092,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams {
        connect_timeout_secs: 8,
        query_timeout_secs: 3600,
        ..Default::default()
    };
    let conn_to = KafkaConnector::new(&ds_to, &adv).unwrap();
    assert_eq!(conn_to.connect_timeout(), std::time::Duration::from_secs(8));
    assert!(conn_to.rpc_timeout() <= std::time::Duration::from_secs(30));

    // 3. Malformed non-DDL Canal JSON objects must return Err instead of Ok(vec![])
    assert!(decode_kafka_message(
        KafkaMessageFormat::Canal,
        "_default",
        "t",
        br#"{"foo":"bar"}"#,
        0
    )
    .is_err());
    assert!(decode_kafka_message(
        KafkaMessageFormat::Canal,
        "_default",
        "t",
        br#"{"type":"INSERT","data":"bad"}"#,
        0
    )
    .is_err());
    assert!(decode_kafka_message(
        KafkaMessageFormat::Canal,
        "_default",
        "t",
        br#"{"type":"INSERT","data":[123]}"#,
        0
    )
    .is_err());
    assert!(decode_kafka_message(
        KafkaMessageFormat::Canal,
        "_default",
        "t",
        br#"{"isDdl":true,"sql":"ALTER TABLE t ADD c INT"}"#,
        0
    )
    .unwrap()
    .is_empty());
    assert!(decode_kafka_message(
        KafkaMessageFormat::Canal,
        "_default",
        "t",
        br#"{"type":"INSERT","data":[]}"#,
        0
    )
    .unwrap()
    .is_empty());
}

#[test]
fn kafka_task_level_override_arbitrary_json_records_op_event_time_and_fail_fast() {
    use crate::codec::{decode_kafka_message_with_config, KafkaDecodeConfig};

    let make_ds = |extra: BTreeMap<String, serde_json::Value>| DataSourceSpec {
        id: 10,
        name: "kafka-ds".into(),
        engine_type: EngineType::Kafka,
        protocol: Some("plaintext".into()),
        host: "127.0.0.1".into(),
        port: 9092,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };

    // 1. Task-level advanced_params override datasource-level extra_config
    let mut ds_extra = BTreeMap::new();
    ds_extra.insert("format".into(), serde_json::json!("canal"));
    ds_extra.insert("auto_offset_reset".into(), serde_json::json!("earliest"));
    let ds = make_ds(ds_extra);

    let adv = EffectiveAdvancedParams {
        kafka_format: Some("json".into()),
        kafka_records_path: Some("$.payload.events[*]".into()),
        kafka_op_path: Some("$.action".into()),
        kafka_delete_values: Some(vec!["REMOVED".into(), "99".into()]),
        kafka_event_time_path: Some("$.ts".into()),
        kafka_auto_offset_reset: Some("latest".into()),
        ..Default::default()
    };

    let conn = KafkaConnector::new(&ds, &adv).unwrap();
    assert_eq!(conn.format, KafkaMessageFormat::Json);
    assert_eq!(conn.auto_offset_reset, "latest");

    // 2. 1-to-N array expansion + nested objects + record/envelope op_path + event_time_path
    let msg = br#"{
        "action": "REMOVED",
        "ts": "2026-12-12T06:00:00Z",
        "payload": {
            "events": [
                {"id": 1, "action": "update", "ts": 1700000005, "user": {"name": "Alice"}},
                null,
                {"id": 2, "ts": "2026-12-12 14:00:00", "user": {"name": "Bob"}},
                {"id": 3, "action": 99, "ts": "not-a-date", "user": {"name": "Carol"}}
            ]
        }
    }"#;
    let evs = decode_kafka_message_with_config(
        &conn.decode_config,
        "_default",
        "nested_events",
        msg,
        1_700_000_000_000,
    )
    .unwrap();
    assert_eq!(evs.len(), 3);
    assert_eq!(evs[0].op, DmlOp::Update);
    assert_eq!(evs[0].event_ts_ms, 1_700_000_005_000);
    assert_eq!(evs[0].row.get("id"), Some(&CellValue::Int(1)));
    assert!(matches!(evs[0].row.get("user"), Some(CellValue::Json(_))));
    assert_eq!(evs[1].op, DmlOp::Delete);
    assert_eq!(evs[1].event_ts_ms, 1_797_055_200_000);
    assert_eq!(evs[2].op, DmlOp::Delete);
    assert_eq!(evs[2].event_ts_ms, 1_797_055_200_000);

    // 3. Top-level array without records_path fails with actionable hint
    let plain_cfg = KafkaDecodeConfig::default();
    let arr_err = decode_kafka_message_with_config(
        &plain_cfg,
        "_default",
        "arr_topic",
        br#"[{"id":1},{"id":2}]"#,
        0,
    )
    .unwrap_err();
    assert!(arr_err.to_string().contains("kafka.records_path=$[*]"));

    let arr_adv = EffectiveAdvancedParams {
        kafka_records_path: Some("$[*]".into()),
        ..Default::default()
    };
    let arr_cfg = KafkaDecodeConfig::from_sources(&make_ds(BTreeMap::new()), &arr_adv).unwrap();
    let arr_evs = decode_kafka_message_with_config(
        &arr_cfg,
        "_default",
        "arr_topic",
        br#"[{"id":1},{"id":2}]"#,
        1000,
    )
    .unwrap();
    assert_eq!(arr_evs.len(), 2);

    // 4. Empty array / missing records_path / null -> Ok(empty)
    assert!(decode_kafka_message_with_config(
        &conn.decode_config,
        "_default",
        "nested_events",
        br#"{"payload":{"events":[]}}"#,
        0
    )
    .unwrap()
    .is_empty());
    assert!(decode_kafka_message_with_config(
        &conn.decode_config,
        "_default",
        "nested_events",
        br#"{"other":1}"#,
        0
    )
    .unwrap()
    .is_empty());

    // 5. Non-object item in expanded array -> Err (dirty record)
    assert!(decode_kafka_message_with_config(
        &conn.decode_config,
        "_default",
        "nested_events",
        br#"{"payload":{"events":["bad_scalar"]}}"#,
        0
    )
    .is_err());

    // 6. Invalid configs must FAIL FAST with FATAL_POLICY_ERROR
    let bad_fmt = EffectiveAdvancedParams {
        kafka_format: Some("protobuf".into()),
        ..Default::default()
    };
    let e1 = KafkaConnector::new(&make_ds(BTreeMap::new()), &bad_fmt)
        .err()
        .expect("invalid format must fail");
    assert!(e1.to_string().contains("FATAL_POLICY_ERROR"));

    let bad_rp = EffectiveAdvancedParams {
        kafka_records_path: Some("$.events[".into()),
        ..Default::default()
    };
    let e2 = KafkaConnector::new(&make_ds(BTreeMap::new()), &bad_rp)
        .err()
        .expect("invalid records_path must fail");
    assert!(e2.to_string().contains("FATAL_POLICY_ERROR"));

    let bad_op = EffectiveAdvancedParams {
        kafka_op_path: Some("$.events[*].op".into()),
        ..Default::default()
    };
    let e3 = KafkaConnector::new(&make_ds(BTreeMap::new()), &bad_op)
        .err()
        .expect("wildcard op_path must fail");
    assert!(e3.to_string().contains("FATAL_POLICY_ERROR"));

    // 7. Bool(false) delete marker, us/ns/float-string timestamps, and Canal null tombstone
    let bool_adv = EffectiveAdvancedParams {
        kafka_op_path: Some("$.active".into()),
        kafka_delete_values: Some(vec!["false".into()]),
        kafka_event_time_path: Some("$.ts".into()),
        ..Default::default()
    };
    let bool_cfg = KafkaDecodeConfig::from_sources(&make_ds(BTreeMap::new()), &bool_adv).unwrap();

    let ev_false = decode_kafka_message_with_config(
        &bool_cfg,
        "_default",
        "t",
        br#"{"id":1,"active":false,"ts":1700000000123456}"#,
        0,
    )
    .unwrap();
    assert_eq!(ev_false.len(), 1);
    assert_eq!(ev_false[0].op, DmlOp::Delete);
    assert_eq!(ev_false[0].event_ts_ms, 1_700_000_000_123);

    let ev_ns = decode_kafka_message_with_config(
        &bool_cfg,
        "_default",
        "t",
        br#"{"id":2,"active":true,"ts":1700000000123456789}"#,
        0,
    )
    .unwrap();
    assert_eq!(ev_ns[0].op, DmlOp::Insert);
    assert_eq!(ev_ns[0].event_ts_ms, 1_700_000_000_123);

    let ev_fstr = decode_kafka_message_with_config(
        &bool_cfg,
        "_default",
        "t",
        br#"{"id":3,"active":true,"ts":"1700000000.456"}"#,
        0,
    )
    .unwrap();
    assert_eq!(ev_fstr[0].event_ts_ms, 1_700_000_000_456);

    let canal_null = decode_kafka_message_with_config(
        &KafkaDecodeConfig::with_format(crate::codec::KafkaMessageFormat::Canal),
        "_default",
        "t",
        b"null",
        0,
    )
    .unwrap();
    assert!(canal_null.is_empty(), "Canal null tombstone must be skipped cleanly");

    let bad_et = EffectiveAdvancedParams {
        kafka_event_time_path: Some("$.events[*].ts".into()),
        ..Default::default()
    };
    let e4 = KafkaConnector::new(&make_ds(BTreeMap::new()), &bad_et)
        .err()
        .expect("wildcard event_time_path must fail");
    assert!(e4.to_string().contains("FATAL_POLICY_ERROR"));

    let bad_reset = EffectiveAdvancedParams {
        kafka_auto_offset_reset: Some("beginning".into()),
        ..Default::default()
    };
    let e5 = KafkaConnector::new(&make_ds(BTreeMap::new()), &bad_reset)
        .err()
        .expect("invalid auto_offset_reset must fail");
    assert!(e5.to_string().contains("FATAL_POLICY_ERROR"));
}

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use rustmq_common::{ByteSize, RustMqError, crc32_parts};
use rustmq_config::{FlushPolicy, RustMqConfig, StorageConfig};
use rustmq_storage::{
    CONSUME_QUEUE_ENTRY_SIZE, ConsumeQueueEntry, FixedIndexLog, HASH_INDEX_ENTRY_SIZE,
    HASH_INDEX_HEADER_SIZE, HASH_SLOT_SIZE, HashIndexConfig, HashIndexHeader, HashIndexLog,
    KvBatchOp, KvNamespace, KvStore, RedbKvStore, SegmentLog, SegmentLogConfig, StorageHub,
};
use tempfile::tempdir;

fn encode_seg_record(flags: u16, payload: &[u8]) -> Vec<u8> {
    let flags_bytes = flags.to_le_bytes();
    let len_bytes = (payload.len() as u32).to_le_bytes();
    let crc = crc32_parts(&[&flags_bytes, &len_bytes, payload]);
    let mut buf = Vec::with_capacity(12 + payload.len());
    buf.extend_from_slice(&0x524Du16.to_le_bytes());
    buf.extend_from_slice(&flags_bytes);
    buf.extend_from_slice(&len_bytes);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn seg_cfg(segment_size: u64, flush_policy: FlushPolicy, interval_ms: u64) -> SegmentLogConfig {
    SegmentLogConfig {
        segment_size,
        flush_policy,
        group_commit_interval_ms: interval_ms,
        group_commit_max_batch_bytes: 256 * 1024,
    }
}

fn hidx_file_size(cfg: HashIndexConfig) -> u64 {
    (HASH_INDEX_HEADER_SIZE
        + (cfg.hash_slot_num as usize) * HASH_SLOT_SIZE
        + (cfg.max_index_num as usize) * HASH_INDEX_ENTRY_SIZE) as u64
}

fn write_hidx_file(dir: &Path, name: &str, cfg: HashIndexConfig, header: HashIndexHeader) {
    let path = dir.join(name);
    let mut f = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    f.set_len(hidx_file_size(cfg)).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&header.to_bytes()).unwrap();
    f.sync_all().unwrap();
}

// ============================================================================
// StorageHub tests (hub.rs)
// ============================================================================

#[tokio::test]
async fn storage_hub_open_stats_and_shutdown_across_engine_modes() {
    // 1. Both engines enabled.
    let dir_both = tempdir().unwrap();
    let mut cfg = RustMqConfig::default();
    cfg.node.data_dir = dir_both.path().to_path_buf();
    cfg.storage.segment_size = ByteSize(64 * ByteSize::KIB);
    cfg.storage.group_commit_max_batch_bytes = ByteSize(32 * ByteSize::KIB);

    let hub = StorageHub::open(&cfg).unwrap();
    hub.meta_kv()
        .put(KvNamespace::MetaCluster, b"term", b"1")
        .unwrap();
    assert_eq!(
        hub.meta_kv()
            .get(KvNamespace::MetaCluster, b"term")
            .unwrap(),
        Some(b"1".to_vec())
    );

    let rmq_log = hub.rabbitmq_log().expect("rabbitmq log enabled");
    let rocket_log = hub.rocketmq_commit_log().expect("rocketmq log enabled");
    rmq_log.append(Bytes::from_static(b"rmq-msg")).await.unwrap();
    rocket_log
        .append(Bytes::from_static(b"rocket-msg"))
        .await
        .unwrap();

    let stats = hub.stats();
    let rmq_stats = stats.rabbitmq_log.expect("rabbitmq stats present");
    let rocket_stats = stats.rocketmq_commit_log.expect("rocketmq stats present");
    assert_eq!(rmq_stats.segment_count, 1);
    assert!(rmq_stats.committed_offset > 0);
    assert_eq!(rocket_stats.segment_count, 1);
    assert!(rocket_stats.committed_offset > 0);
    hub.shutdown().await.unwrap();

    // 2. RabbitMQ only.
    let dir_rmq = tempdir().unwrap();
    let mut rmq_only = cfg.clone();
    rmq_only.node.data_dir = dir_rmq.path().to_path_buf();
    rmq_only.rocketmq.enabled = false;
    let hub_rmq = StorageHub::open(&rmq_only).unwrap();
    assert!(hub_rmq.rabbitmq_log().is_some());
    assert!(hub_rmq.rocketmq_commit_log().is_none());
    let stats = hub_rmq.stats();
    assert!(stats.rabbitmq_log.is_some());
    assert!(stats.rocketmq_commit_log.is_none());
    hub_rmq.shutdown().await.unwrap();

    // 3. RocketMQ only.
    let dir_rocket = tempdir().unwrap();
    let mut rocket_only = cfg;
    rocket_only.node.data_dir = dir_rocket.path().to_path_buf();
    rocket_only.rabbitmq.enabled = false;
    let hub_rocket = StorageHub::open(&rocket_only).unwrap();
    assert!(hub_rocket.rabbitmq_log().is_none());
    assert!(hub_rocket.rocketmq_commit_log().is_some());
    let stats = hub_rocket.stats();
    assert!(stats.rabbitmq_log.is_none());
    assert!(stats.rocketmq_commit_log.is_some());
    hub_rocket.shutdown().await.unwrap();
}

// ============================================================================
// RedbKvStore tests (kv.rs)
// ============================================================================

#[test]
fn kv_store_batch_delete_range_prefix_edges_and_errors() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("nested/sub/meta.redb");
    let store = RedbKvStore::open(&db_path).unwrap();

    // Empty write_batch is a fast no-op.
    store.write_batch(&[]).unwrap();

    // Missing delete returns false.
    assert!(!store.delete(KvNamespace::MetaCluster, b"absent").unwrap());

    // Exercise all 5 namespaces including RabbitMqQueueState & MetaCluster.
    let namespaces = [
        KvNamespace::MetaCluster,
        KvNamespace::RabbitMqMeta,
        KvNamespace::RabbitMqQueueState,
        KvNamespace::RocketMqMeta,
        KvNamespace::RocketMqOffsets,
    ];
    for (i, ns) in namespaces.iter().enumerate() {
        store
            .put(*ns, b"probe", format!("ns-{i}").as_bytes())
            .unwrap();
        assert_eq!(
            store.get(*ns, b"probe").unwrap(),
            Some(format!("ns-{i}").into_bytes())
        );
    }

    // Batch with Put and Delete across namespaces.
    store
        .write_batch(&[
            KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key: b"k2".to_vec(),
                value: b"v2".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key: b"k3".to_vec(),
                value: b"v3".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::RabbitMqQueueState,
                key: b"k4".to_vec(),
                value: b"v4".to_vec(),
            },
            KvBatchOp::Delete {
                namespace: KvNamespace::RabbitMqQueueState,
                key: b"probe".to_vec(),
            },
        ])
        .unwrap();
    assert_eq!(
        store.get(KvNamespace::RabbitMqQueueState, b"probe").unwrap(),
        None
    );

    // range() half-open [start, end).
    let ranged = store
        .range(KvNamespace::RabbitMqQueueState, b"k2", b"k4")
        .unwrap();
    assert_eq!(
        ranged,
        vec![
            (b"k2".to_vec(), b"v2".to_vec()),
            (b"k3".to_vec(), b"v3".to_vec()),
        ]
    );
    assert!(
        store
            .range(KvNamespace::RabbitMqQueueState, b"k4", b"k4")
            .unwrap()
            .is_empty()
    );

    // scan_prefix with empty prefix returns every key in namespace.
    let all = store
        .scan_prefix(KvNamespace::RabbitMqQueueState, b"")
        .unwrap();
    assert_eq!(all.len(), 4);

    // scan_prefix edge cases: trailing 0xFF and all-0xFF (unbounded upper bound).
    store
        .write_batch(&[
            KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: vec![0x01, 0xFF, 0x00],
                value: b"a".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: vec![0x02, 0x00],
                value: b"b".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: vec![0xFF, 0xFF, 0x01],
                value: b"c".to_vec(),
            },
            KvBatchOp::Put {
                namespace: KvNamespace::MetaCluster,
                key: vec![0xFF, 0xFF, 0xFE],
                value: b"d".to_vec(),
            },
        ])
        .unwrap();

    let trailing_ff = store
        .scan_prefix(KvNamespace::MetaCluster, &[0x01, 0xFF])
        .unwrap();
    assert_eq!(trailing_ff, vec![(vec![0x01, 0xFF, 0x00], b"a".to_vec())]);

    let all_ff = store
        .scan_prefix(KvNamespace::MetaCluster, &[0xFF, 0xFF])
        .unwrap();
    assert_eq!(
        all_ff,
        vec![
            (vec![0xFF, 0xFF, 0x01], b"c".to_vec()),
            (vec![0xFF, 0xFF, 0xFE], b"d".to_vec()),
        ]
    );
    drop(store);

    // Reopen verifies persistence.
    let reopened = RedbKvStore::open(&db_path).unwrap();
    assert_eq!(
        reopened.get(KvNamespace::RabbitMqQueueState, b"k2").unwrap(),
        Some(b"v2".to_vec())
    );
    drop(reopened);

    // Opening a corrupt non-redb file exercises map_redb_err -> RustMqError::Kv.
    let corrupt_path = dir.path().join("corrupt.redb");
    fs::write(&corrupt_path, b"not-a-valid-redb-database-file-contents").unwrap();
    assert!(matches!(
        RedbKvStore::open(&corrupt_path),
        Err(RustMqError::Kv(_))
    ));

    // Parent path is a regular file -> create_dir_all returns Io error.
    let file_as_parent = dir.path().join("regular_file");
    fs::write(&file_as_parent, b"blocker").unwrap();
    assert!(matches!(
        RedbKvStore::open(file_as_parent.join("meta.redb")),
        Err(RustMqError::Io(_))
    ));
}

// ============================================================================
// FixedIndexLog tests (fixed_index.rs)
// ============================================================================

#[test]
fn fixed_index_config_reopen_torn_tail_discovery_and_read_batch_edges() {
    let dir = tempdir().unwrap();

    // Invalid entry size (0) or entries_per_segment (0).
    assert!(matches!(
        FixedIndexLog::<0>::open(dir.path(), 4),
        Err(RustMqError::Config(_))
    ));
    assert!(matches!(
        FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 0),
        Err(RustMqError::Config(_))
    ));

    // Append 9 individual entries via append() across 3 segments (entries_per_segment = 4).
    {
        let idx = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 4).unwrap();
        for i in 0..9i64 {
            let entry = ConsumeQueueEntry {
                commit_log_offset: i * 64,
                size: 64,
                tags_code: 100 + i,
            }
            .to_bytes();
            assert_eq!(idx.append(&entry).unwrap(), i as u64);
        }
        idx.sync().unwrap();
    }

    // Add an unrelated subdirectory, a non-.idx file, and a 7-byte torn tail on active segment.
    fs::create_dir(dir.path().join("ignored_subdir")).unwrap();
    fs::write(dir.path().join("notes.txt"), b"ignore me").unwrap();
    let active_seg = dir.path().join("00000000000000000008.idx");
    let mut f = OpenOptions::new().append(true).open(&active_seg).unwrap();
    f.write_all(&[1, 2, 3, 4, 5, 6, 7]).unwrap();
    f.sync_all().unwrap();
    drop(f);

    // Reopen recovers sealed segments, truncates torn tail, and ignores unrelated files/dirs.
    let reopened = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 4).unwrap();
    assert_eq!(reopened.min_index(), 0);
    assert_eq!(reopened.next_index(), 9);
    assert_eq!(fs::metadata(&active_seg).unwrap().len(), CONSUME_QUEUE_ENTRY_SIZE as u64);

    // Empty append_batch and edge read_batch inputs.
    assert_eq!(reopened.append_batch(&[]).unwrap(), 9);
    assert!(reopened.read_batch(0, 0).unwrap().is_empty());
    assert!(reopened.read_batch(9, 4).unwrap().is_empty());
    assert!(matches!(
        reopened.read_batch(10, 4),
        Err(RustMqError::OffsetOutOfRange { requested: 10, .. })
    ));

    // truncate_before with nothing eligible returns 0.
    assert_eq!(reopened.truncate_before(0).unwrap(), 0);
    assert_eq!(reopened.truncate_before(3).unwrap(), 0);

    // Truncate first segment (0..4), then read_batch before min_index fails.
    assert_eq!(reopened.truncate_before(4).unwrap(), 1);
    assert_eq!(reopened.min_index(), 4);
    assert!(matches!(
        reopened.read_batch(2, 2),
        Err(RustMqError::OffsetOutOfRange { requested: 2, .. })
    ));

    // Corrupt non-numeric .idx filename fails discovery with StorageCorrupt.
    let corrupt_dir = tempdir().unwrap();
    fs::write(corrupt_dir.path().join("corrupt.idx"), b"").unwrap();
    assert!(matches!(
        FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(corrupt_dir.path(), 4),
        Err(RustMqError::StorageCorrupt(_))
    ));
}

#[test]
fn fixed_index_mid_batch_roll_failure_and_sparse_gap_handling() {
    // 1. Mid-batch roll failure preserves already-written entries and returns Io error.
    let dir = tempdir().unwrap();
    let idx = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(dir.path(), 4).unwrap();
    // Blocker directory at next rolled segment path forces roll_segment to fail.
    let blocker = dir.path().join("00000000000000000004.idx");
    fs::create_dir(&blocker).unwrap();

    let batch: Vec<_> = (0..6i64)
        .map(|i| {
            ConsumeQueueEntry {
                commit_log_offset: i * 10,
                size: 10,
                tags_code: i,
            }
            .to_bytes()
        })
        .collect();
    assert!(matches!(idx.append_batch(&batch), Err(RustMqError::Io(_))));
    assert_eq!(idx.next_index(), 4);
    assert_eq!(
        ConsumeQueueEntry::from_bytes(&idx.read(3).unwrap()).commit_log_offset,
        30
    );

    // 2. Sparse non-contiguous index segments on disk (0..4 and 8..12).
    let sparse_dir = tempdir().unwrap();
    let four_entries: Vec<u8> = (0..4i64)
        .flat_map(|i| {
            ConsumeQueueEntry {
                commit_log_offset: i * 100,
                size: 100,
                tags_code: i,
            }
            .to_bytes()
        })
        .collect();
    fs::write(sparse_dir.path().join("00000000000000000000.idx"), &four_entries).unwrap();
    fs::write(sparse_dir.path().join("00000000000000000008.idx"), &four_entries).unwrap();

    let sparse = FixedIndexLog::<CONSUME_QUEUE_ENTRY_SIZE>::open(sparse_dir.path(), 4).unwrap();
    assert_eq!(sparse.min_index(), 0);
    assert_eq!(sparse.next_index(), 12);
    assert_eq!(sparse.read_batch(0, 4).unwrap().len(), 4);
    assert_eq!(sparse.read_batch(8, 4).unwrap().len(), 4);
    // Reading inside the missing gap [4, 8) skips past seg 0 (cursor >= seg_end) and errors on seg 1 (cursor < base).
    assert!(matches!(
        sparse.read_batch(5, 2),
        Err(RustMqError::OffsetOutOfRange { requested: 5, .. })
    ));
}

// ============================================================================
// HashIndexLog tests (hash_index.rs)
// ============================================================================

#[test]
fn hash_index_config_query_edges_unlimited_files_and_discovery() {
    let dir = tempdir().unwrap();

    // Exceeding i32::MAX for hash_slot_num or max_index_num is rejected.
    assert!(matches!(
        HashIndexLog::open(
            dir.path(),
            HashIndexConfig {
                hash_slot_num: (i32::MAX as u32) + 1,
                max_index_num: 16,
                max_files: 4,
            }
        ),
        Err(RustMqError::Config(_))
    ));
    assert!(matches!(
        HashIndexLog::open(
            dir.path(),
            HashIndexConfig {
                hash_slot_num: 16,
                max_index_num: (i32::MAX as u32) + 1,
                max_files: 4,
            }
        ),
        Err(RustMqError::Config(_))
    ));

    // Unlimited files (max_files = 0): no eviction on roll.
    let cfg = HashIndexConfig {
        hash_slot_num: 8,
        max_index_num: 3, // 2 entries per segment
        max_files: 0,
    };
    let idx = HashIndexLog::open(dir.path(), cfg).unwrap();

    // Query on empty segment + zero max_num + inverted timestamp range.
    assert!(idx.query_key("k", 10, 0, i64::MAX).unwrap().is_empty());
    assert!(idx.query_key("k", 0, 0, i64::MAX).unwrap().is_empty());
    assert!(idx.query_key("k", 10, 500, 100).unwrap().is_empty());

    // phy_offset > i64::MAX rejected with Config error.
    assert!(matches!(
        idx.put_key("k", (i64::MAX as u64) + 1, 1_000),
        Err(RustMqError::Config(_))
    ));

    let base_ts = 1_700_000_000_000i64;
    for i in 0..7u64 {
        idx.put_key("k", (i + 1) * 10, base_ts + (i as i64) * 5_000)
            .unwrap();
    }
    assert_eq!(idx.file_count(), 4);

    // truncate_older_than with cutoff earlier than all segments removes 0.
    assert_eq!(idx.truncate_older_than(0).unwrap(), 0);

    // Externally remove oldest sealed .hidx file; truncate_older_than tolerates missing file.
    let mut hidx_files: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    hidx_files.sort();
    fs::remove_file(&hidx_files[0]).unwrap();
    assert_eq!(idx.truncate_older_than(base_ts + 7_000).unwrap(), 1);
    assert_eq!(idx.file_count(), 3);
    drop(idx);

    // Subdirectory and non-.hidx files are ignored on reopen.
    fs::create_dir(dir.path().join("subdir")).unwrap();
    fs::write(dir.path().join("readme.txt"), b"ok").unwrap();
    let reopened = HashIndexLog::open(dir.path(), cfg).unwrap();
    assert_eq!(reopened.file_count(), 3);
    drop(reopened);

    // Eviction during roll tolerates an already-unlinked oldest segment.
    let evict_dir = tempdir().unwrap();
    let evict_cfg = HashIndexConfig {
        hash_slot_num: 4,
        max_index_num: 2, // 1 entry per segment
        max_files: 2,
    };
    let evict_idx = HashIndexLog::open(evict_dir.path(), evict_cfg).unwrap();
    evict_idx.put_key("a", 1, base_ts).unwrap();
    evict_idx.put_key("a", 2, base_ts + 1_000).unwrap();
    let mut evict_files: Vec<_> = fs::read_dir(evict_dir.path())
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    evict_files.sort();
    fs::remove_file(&evict_files[0]).unwrap();
    evict_idx.put_key("a", 3, base_ts + 2_000).unwrap();
    assert_eq!(evict_idx.file_count(), 2);

    // Discovery rejects malformed .hidx filenames.
    for bad_name in [
        "nohyphen.hidx",
        "notanumber-0000000001.hidx",
        "00000000000000000001-badseq.hidx",
    ] {
        let bad_dir = tempdir().unwrap();
        fs::write(bad_dir.path().join(bad_name), b"").unwrap();
        assert!(
            matches!(
                HashIndexLog::open(bad_dir.path(), cfg),
                Err(RustMqError::StorageCorrupt(_))
            ),
            "expected '{bad_name}' to fail with StorageCorrupt"
        );
    }
}

#[test]
fn hash_index_corrupt_headers_chains_stale_slot_roll_error_and_seq_overflow() {
    let cfg = HashIndexConfig {
        hash_slot_num: 1,
        max_index_num: 4,
        max_files: 8,
    };

    // 1. Corrupt headers: index_count < 1, index_count > max_index_num,
    //    hash_slot_count < 0, hash_slot_count > hash_slot_num, inverted timestamps.
    let bad_headers = [
        HashIndexHeader {
            index_count: 0,
            ..HashIndexHeader::empty()
        },
        HashIndexHeader {
            index_count: 5,
            ..HashIndexHeader::empty()
        },
        HashIndexHeader {
            hash_slot_count: -1,
            ..HashIndexHeader::empty()
        },
        HashIndexHeader {
            hash_slot_count: 2,
            ..HashIndexHeader::empty()
        },
        HashIndexHeader {
            begin_timestamp: 2_000,
            end_timestamp: 1_000,
            index_count: 2,
            ..HashIndexHeader::empty()
        },
    ];
    for (i, hdr) in bad_headers.into_iter().enumerate() {
        let d = tempdir().unwrap();
        write_hidx_file(d.path(), "00000000000000000001-0000000000.hidx", cfg, hdr);
        assert!(
            matches!(
                HashIndexLog::open(d.path(), cfg),
                Err(RustMqError::StorageCorrupt(_))
            ),
            "bad header case {i} should fail"
        );
    }

    // 2. Sequence overflow on open (max_seq == u64::MAX).
    let d_ovf = tempdir().unwrap();
    write_hidx_file(
        d_ovf.path(),
        &format!("00000000000000000001-{}.hidx", u64::MAX),
        cfg,
        HashIndexHeader::empty(),
    );
    assert!(matches!(
        HashIndexLog::open(d_ovf.path(), cfg),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 3. Sequence overflow during roll (initial seq == u64::MAX - 1).
    let roll_cfg = HashIndexConfig {
        hash_slot_num: 1,
        max_index_num: 2, // 1 entry per segment
        max_files: 8,
    };
    let d_roll_ovf = tempdir().unwrap();
    write_hidx_file(
        d_roll_ovf.path(),
        &format!("00000000000000000001-{}.hidx", u64::MAX - 1),
        roll_cfg,
        HashIndexHeader::empty(),
    );
    let idx = HashIndexLog::open(d_roll_ovf.path(), roll_cfg).unwrap();
    idx.put_key("k", 10, 1_000).unwrap();
    assert!(matches!(
        idx.put_key("k", 20, 2_000),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 4. create_segment_file failure cleans up .tmp when rename target is a directory.
    let d_rename_fail = tempdir().unwrap();
    write_hidx_file(
        d_rename_fail.path(),
        &format!("{:020}-0000000000.hidx", u64::MAX),
        roll_cfg,
        HashIndexHeader::empty(),
    );
    let idx = HashIndexLog::open(d_rename_fail.path(), roll_cfg).unwrap();
    idx.put_key("k", 10, 1_000).unwrap();
    let blocker = d_rename_fail
        .path()
        .join(format!("{:020}-0000000001.hidx", u64::MAX));
    fs::create_dir(&blocker).unwrap();
    assert!(matches!(
        idx.put_key("k", 20, 2_000),
        Err(RustMqError::Io(_))
    ));
    let tmp_path = d_rename_fail
        .path()
        .join(format!("{:020}-0000000001.hidx.tmp", u64::MAX));
    assert!(!tmp_path.exists(), "failed segment creation must remove .tmp file");

    // 5. Stale slot head recovery + negative time_diff skip + corrupt chain detection.
    let d_chain = tempdir().unwrap();
    let seg_name = "00000000000000000001-0000000000.hidx";
    write_hidx_file(d_chain.path(), seg_name, cfg, HashIndexHeader::empty());
    let seg_path = d_chain.path().join(seg_name);
    {
        // Write stale slot head (999 >= index_count 1) into slot 0.
        let mut f = OpenOptions::new().read(true).write(true).open(&seg_path).unwrap();
        f.seek(SeekFrom::Start(HASH_INDEX_HEADER_SIZE as u64)).unwrap();
        f.write_all(&999i32.to_be_bytes()).unwrap();
        f.sync_all().unwrap();
    }
    let idx = HashIndexLog::open(d_chain.path(), cfg).unwrap();
    idx.put_key("order", 100, 10_000).unwrap();
    idx.put_key("order", 200, 15_000).unwrap();
    assert_eq!(idx.query_key("order", 10, 0, i64::MAX).unwrap(), vec![200, 100]);

    // Entry 2 starts at header(40) + 1*slot(4) + 2*entry(20) = 84.
    let entry2_offset = (HASH_INDEX_HEADER_SIZE + HASH_SLOT_SIZE + 2 * HASH_INDEX_ENTRY_SIZE) as u64;
    {
        // Corrupt entry 2 time_diff (bytes 12..16) to -1: skipped without error; entry 1 still returned.
        let mut f = OpenOptions::new().read(true).write(true).open(&seg_path).unwrap();
        f.seek(SeekFrom::Start(entry2_offset + 12)).unwrap();
        f.write_all(&(-1i32).to_be_bytes()).unwrap();
        f.sync_all().unwrap();
    }
    assert_eq!(idx.query_key("order", 10, 0, i64::MAX).unwrap(), vec![100]);

    {
        // Corrupt entry 2 prev_slot_index (bytes 16..20) to self-loop (2 >= next_idx 2).
        let mut f = OpenOptions::new().read(true).write(true).open(&seg_path).unwrap();
        f.seek(SeekFrom::Start(entry2_offset + 16)).unwrap();
        f.write_all(&2i32.to_be_bytes()).unwrap();
        f.sync_all().unwrap();
    }
    assert!(matches!(
        idx.query_key("order", 10, 0, i64::MAX),
        Err(RustMqError::StorageCorrupt(_))
    ));
}

// ============================================================================
// SegmentLog tests (segment_log.rs)
// ============================================================================

#[tokio::test]
async fn segment_log_config_edges_sync_drop_and_shutdown_guards() {
    let from_storage = SegmentLogConfig::from_storage_config(&StorageConfig::default()).unwrap();
    assert_eq!(from_storage.segment_size, ByteSize::GIB);

    let dir = tempdir().unwrap();
    assert!(matches!(
        SegmentLog::open(dir.path(), seg_cfg(75, FlushPolicy::Sync, 0)),
        Err(RustMqError::Config(_))
    ));

    let log = SegmentLog::open(dir.path(), seg_cfg(256, FlushPolicy::Sync, 0)).unwrap();
    assert_eq!(log.dir(), dir.path());

    // Empty batch is a no-op.
    assert!(log.append_batch(Vec::new()).await.unwrap().is_empty());

    // Zero-length payload record round-trips cleanly.
    let zero_loc = log.append(Bytes::new()).await.unwrap();
    let zero_rec = log.read_at(zero_loc.offset).unwrap();
    assert!(zero_rec.payload.is_empty());

    // Oversized payload rejected with RecordTooLarge.
    let too_big = Bytes::from(vec![b'x'; 250]);
    assert!(matches!(
        log.append(too_big).await,
        Err(RustMqError::RecordTooLarge { .. })
    ));

    // scan_from boundary cases.
    assert!(log.scan_from(0, 0).unwrap().is_empty());
    assert!(log.scan_from(log.committed_offset(), 10).unwrap().is_empty());
    assert!(matches!(
        log.scan_from(log.committed_offset() + 1, 10),
        Err(RustMqError::OffsetOutOfRange { .. })
    ));

    log.sync().await.unwrap();

    // Duration::MAX overflows SystemTime::checked_sub -> returns Ok(0).
    assert_eq!(log.truncate_older_than(Duration::MAX).await.unwrap(), 0);

    // Close is idempotent; subsequent write/admin calls fail with Shutdown.
    log.close().await.unwrap();
    log.close().await.unwrap();

    assert!(matches!(
        log.append(Bytes::from_static(b"x")).await,
        Err(RustMqError::Shutdown(_))
    ));
    assert!(matches!(log.sync().await, Err(RustMqError::Shutdown(_))));
    assert!(matches!(
        log.truncate_before(0).await,
        Err(RustMqError::Shutdown(_))
    ));
    assert!(matches!(
        log.truncate_older_than(Duration::from_secs(1)).await,
        Err(RustMqError::Shutdown(_))
    ));

    // Dropping without explicit close() flushes and shuts down the IO thread cleanly.
    let drop_dir = tempdir().unwrap();
    let offset = {
        let log = SegmentLog::open(drop_dir.path(), seg_cfg(256, FlushPolicy::Async, 0)).unwrap();
        log.append(Bytes::from_static(b"dropped-cleanly"))
            .await
            .unwrap()
            .offset
    };
    let reopened = SegmentLog::open(drop_dir.path(), seg_cfg(256, FlushPolicy::Sync, 0)).unwrap();
    assert_eq!(
        reopened.read_at(offset).unwrap().payload,
        Bytes::from_static(b"dropped-cleanly")
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn segment_log_group_commit_interval_and_deferred_commands() {
    let dir = tempdir().unwrap();
    let log = SegmentLog::open(dir.path(), seg_cfg(4096, FlushPolicy::GroupCommit, 25)).unwrap();

    // Single append exercises deadline wait & timeout in recv_deadline.
    let loc0 = log.append(Bytes::from_static(b"solo")).await.unwrap();
    assert_eq!(log.read_at(loc0.offset).unwrap().payload, Bytes::from_static(b"solo"));

    // Coalesce multiple appends + a non-append (Sync) command arriving during recv_deadline,
    // exercising deferred_cmd handoff on the next worker loop iteration.
    let (r1, r2, sync_res) = tokio::join!(
        log.append(Bytes::from_static(b"batched-1")),
        async {
            tokio::time::sleep(Duration::from_millis(2)).await;
            log.append(Bytes::from_static(b"batched-2")).await
        },
        async {
            tokio::time::sleep(Duration::from_millis(4)).await;
            log.sync().await
        }
    );
    let loc1 = r1.unwrap();
    let loc2 = r2.unwrap();
    sync_res.unwrap();
    assert_eq!(
        log.read_at(loc1.offset).unwrap().payload,
        Bytes::from_static(b"batched-1")
    );
    assert_eq!(
        log.read_at(loc2.offset).unwrap().payload,
        Bytes::from_static(b"batched-2")
    );
    log.close().await.unwrap();

    // Also exercise immediate try_recv hitting a non-Append command (deferred_cmd via try_recv).
    let dir2 = tempdir().unwrap();
    let log2 = SegmentLog::open(dir2.path(), seg_cfg(4096, FlushPolicy::GroupCommit, 0)).unwrap();
    for _ in 0..8 {
        let (a, b, s) = tokio::join!(
            log2.append(Bytes::from_static(b"fast-1")),
            log2.append(Bytes::from_static(b"fast-2")),
            log2.sync(),
        );
        a.unwrap();
        b.unwrap();
        s.unwrap();
    }
    log2.close().await.unwrap();
}

#[tokio::test]
async fn segment_log_group_commit_batch_roll_error_and_partial_isolation() {
    // Case A: Two coalesced requests in one group-commit batch where req 1 triggers
    // flush_buffer_and_roll() (req_total_bytes <= segment_size) and fails on a blocker dir.
    let dir_a = tempdir().unwrap();
    let log_a = SegmentLog::open(dir_a.path(), seg_cfg(100, FlushPolicy::GroupCommit, 60)).unwrap();
    let blocker_a = dir_a.path().join("00000000000000000072.seg");
    fs::create_dir(&blocker_a).unwrap();

    let (ra0, ra1) = tokio::join!(
        log_a.append(Bytes::from(vec![b'a'; 60])), // 72B total
        log_a.append(Bytes::from(vec![b'b'; 60])), // 72B total -> triggers roll to 72
    );
    assert!(ra0.is_err());
    assert!(ra1.is_err());
    assert_eq!(log_a.committed_offset(), 0);
    fs::remove_dir(&blocker_a).unwrap();
    let after = log_a.append(Bytes::from_static(b"ok")).await.unwrap();
    assert_eq!(after.offset, 0);
    log_a.close().await.unwrap();

    // Case B: Coalesced batch where req 0 fits in active segment (32B) and req 1 spans multiple
    // segments (> 100B). First verify clean commit of both requests.
    let dir_b = tempdir().unwrap();
    let log_b = SegmentLog::open(dir_b.path(), seg_cfg(100, FlushPolicy::GroupCommit, 60)).unwrap();
    let (rb0, rb1) = tokio::join!(
        log_b.append(Bytes::from(vec![b'x'; 20])), // 32B
        log_b.append_batch(vec![
            Bytes::from(vec![b'y'; 60]), // 72B
            Bytes::from(vec![b'z'; 60]), // 72B (total 144B > 100B)
        ]),
    );
    let loc_b0 = rb0.unwrap();
    let locs_b1 = rb1.unwrap();
    assert_eq!(loc_b0.offset, 0);
    assert_eq!(locs_b1.len(), 2);
    assert_eq!(log_b.read_at(loc_b0.offset).unwrap().payload, Bytes::from(vec![b'x'; 20]));
    assert_eq!(log_b.read_at(locs_b1[1].offset).unwrap().payload, Bytes::from(vec![b'z'; 60]));
    log_b.close().await.unwrap();

    // Case C: Partial-batch commit isolation when req 0 commits before req 1 (> segment_size)
    // fails mid-roll: req 0 MUST still succeed while req 1 fails and rolls back cleanly.
    let dir_c = tempdir().unwrap();
    let log_c = SegmentLog::open(dir_c.path(), seg_cfg(100, FlushPolicy::GroupCommit, 60)).unwrap();
    // req 0 commits 0..32; req 1 rec 0 rolls to 32 (32..104); rec 1 rolls to 104 (104..176); rec 2 tries 176.
    let blocker_c = dir_c.path().join("00000000000000000176.seg");
    fs::create_dir(&blocker_c).unwrap();
    let (rc0, rc1) = tokio::join!(
        log_c.append(Bytes::from(vec![b'p'; 20])),
        log_c.append_batch(vec![
            Bytes::from(vec![b'1'; 60]),
            Bytes::from(vec![b'2'; 60]),
            Bytes::from(vec![b'3'; 60]),
        ]),
    );
    let loc_c0 = rc0.expect("already-committed req 0 must succeed despite req 1 rollback");
    assert!(rc1.is_err(), "req 1 must fail on segment 176 blocker");
    assert_eq!(loc_c0.offset, 0);
    assert_eq!(log_c.committed_offset(), 32);
    assert_eq!(log_c.read_at(0).unwrap().payload, Bytes::from(vec![b'p'; 20]));
    log_c.close().await.unwrap();
}

#[tokio::test]
async fn segment_log_discovery_sparse_corrupt_and_all_recovery_branches() {
    // 1. discover_segments ignores subdirs, extensionless files, and non-.seg files.
    let d_disc = tempdir().unwrap();
    fs::create_dir(d_disc.path().join("subdir")).unwrap();
    fs::write(d_disc.path().join("README"), b"no ext").unwrap();
    fs::write(d_disc.path().join("notes.txt"), b"other ext").unwrap();
    let log = SegmentLog::open(d_disc.path(), seg_cfg(256, FlushPolicy::Sync, 0)).unwrap();
    assert_eq!(log.stats().segment_count, 1);
    log.close().await.unwrap();

    // Non-numeric .seg stem fails with StorageCorrupt.
    let d_bad_name = tempdir().unwrap();
    fs::write(d_bad_name.path().join("badname.seg"), b"").unwrap();
    assert!(matches!(
        SegmentLog::open(d_bad_name.path(), seg_cfg(256, FlushPolicy::Sync, 0)),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 2. Overlapping segments detected on open.
    let d_overlap = tempdir().unwrap();
    fs::write(
        d_overlap.path().join("00000000000000000000.seg"),
        encode_seg_record(0, b"0123456789"), // 22 bytes (ends at 22 > 10)
    )
    .unwrap();
    fs::write(d_overlap.path().join("00000000000000000010.seg"), b"").unwrap();
    assert!(matches!(
        SegmentLog::open(d_overlap.path(), seg_cfg(256, FlushPolicy::Sync, 0)),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 3. Sealed segment base_offset + len overflow.
    let d_sealed_ovf = tempdir().unwrap();
    fs::write(
        d_sealed_ovf
            .path()
            .join(format!("{:020}.seg", u64::MAX - 5)),
        [0u8; 10],
    )
    .unwrap();
    fs::write(
        d_sealed_ovf.path().join(format!("{:020}.seg", u64::MAX)),
        b"",
    )
    .unwrap();
    assert!(matches!(
        SegmentLog::open(d_sealed_ovf.path(), seg_cfg(256, FlushPolicy::Sync, 0)),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 4. Active segment base_offset + valid_len overflow.
    let d_active_ovf = tempdir().unwrap();
    fs::write(
        d_active_ovf
            .path()
            .join(format!("{:020}.seg", u64::MAX - 5)),
        encode_seg_record(0, b""), // valid 12-byte record
    )
    .unwrap();
    assert!(matches!(
        SegmentLog::open(d_active_ovf.path(), seg_cfg(256, FlushPolicy::Sync, 0)),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // 5. Sparse non-contiguous segments (gap 16..100) + read corruption detection.
    let d_sparse = tempdir().unwrap();
    let seg0_path = d_sparse.path().join("00000000000000000000.seg");
    let seg1_path = d_sparse.path().join("00000000000000000100.seg");
    fs::write(&seg0_path, encode_seg_record(1, b"abcd")).unwrap(); // 16 bytes
    fs::write(&seg1_path, encode_seg_record(2, b"wxyz")).unwrap(); // 16 bytes -> committed = 116

    let sparse = SegmentLog::open(d_sparse.path(), seg_cfg(256, FlushPolicy::Sync, 0)).unwrap();
    // Offset inside gap fails read_at with OffsetOutOfRange.
    assert!(matches!(
        sparse.read_at(50),
        Err(RustMqError::OffsetOutOfRange { requested: 50, .. })
    ));
    // scan_from inside gap jumps cleanly to next segment base_offset (100).
    let scanned = sparse.scan_from(50, 10).unwrap();
    assert_eq!(scanned.len(), 1);
    assert_eq!(scanned[0].offset, 100);
    assert_eq!(scanned[0].payload, Bytes::from_static(b"wxyz"));

    // Unaligned read near end (< 12 bytes remaining) -> StorageCorrupt("truncated header").
    assert!(matches!(
        sparse.read_at(112),
        Err(RustMqError::StorageCorrupt(_))
    ));
    // Unaligned mid-record read (wrong magic) -> StorageCorrupt("invalid record magic").
    assert!(matches!(
        sparse.read_at(2),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Corrupt payload_len in sealed seg0 to exceed segment boundary -> StorageCorrupt.
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&seg0_path).unwrap();
        f.seek(SeekFrom::Start(4)).unwrap();
        f.write_all(&1_000_000u32.to_le_bytes()).unwrap();
        f.sync_all().unwrap();
    }
    assert!(matches!(
        sparse.read_at(0),
        Err(RustMqError::StorageCorrupt(_))
    ));

    // Externally unlink seg0 before truncate_before to exercise missing-file warning branch.
    fs::remove_file(&seg0_path).unwrap();
    assert_eq!(sparse.truncate_before(100).await.unwrap(), 1);
    sparse.close().await.unwrap();

    // 6. All active segment torn-tail recovery branches (empty payload, invalid magic,
    //    incomplete payload, and CRC32 mismatch).
    let d_rec = tempdir().unwrap();
    let active_path = d_rec.path().join("00000000000000000000.seg");
    let valid_prefix = [encode_seg_record(0, b""), encode_seg_record(3, b"keep")].concat();
    let valid_len = valid_prefix.len() as u64;

    let torn_cases: Vec<(&str, Vec<u8>)> = vec![
        ("invalid_magic", vec![0x00; 16]),
        (
            "incomplete_payload",
            [
                0x524Du16.to_le_bytes().as_slice(),
                &0u16.to_le_bytes(),
                &50u32.to_le_bytes(),
                &0u32.to_le_bytes(),
                &[b'a'; 10],
            ]
            .concat(),
        ),
        (
            "crc_mismatch",
            {
                let mut rec = encode_seg_record(0, b"good");
                *rec.last_mut().unwrap() ^= 0xFF;
                rec
            },
        ),
    ];

    for (label, torn_tail) in torn_cases {
        let mut data = valid_prefix.clone();
        data.extend_from_slice(&torn_tail);
        fs::write(&active_path, &data).unwrap();

        let recovered = SegmentLog::open(d_rec.path(), seg_cfg(256, FlushPolicy::Sync, 0)).unwrap();
        assert_eq!(
            recovered.committed_offset(),
            valid_len,
            "torn-tail case '{label}' must truncate back to valid_len"
        );
        let recs = recovered.scan_from(0, 10).unwrap();
        assert_eq!(recs.len(), 2);
        assert!(recs[0].payload.is_empty());
        assert_eq!(recs[1].payload, Bytes::from_static(b"keep"));
        recovered.close().await.unwrap();
    }
}

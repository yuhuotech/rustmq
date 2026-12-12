use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use rustmq_common::{ByteSize, Result};
use rustmq_config::FlushPolicy;
use rustmq_storage::{SegmentLog, SegmentLogConfig};

pub struct BenchOptions {
    pub records: usize,
    pub payload_bytes: usize,
    pub concurrency: usize,
    pub flush_policy: FlushPolicy,
    pub segment_size: u64,
}

pub async fn run_storage_benchmark(dir: &Path, opts: BenchOptions) -> Result<()> {
    let log = Arc::new(SegmentLog::open(
        dir,
        SegmentLogConfig {
            segment_size: opts.segment_size,
            flush_policy: opts.flush_policy,
            group_commit_interval_ms: 0,
            group_commit_max_batch_bytes: (4 * ByteSize::MIB) as usize,
        },
    )?);

    let payload = Bytes::from(vec![b'x'; opts.payload_bytes]);
    let workers = opts.concurrency.max(1);
    let per_worker = opts.records / workers;
    let remainder = opts.records % workers;

    let start = Instant::now();
    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let count = per_worker + usize::from(w < remainder);
        let log = Arc::clone(&log);
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..count {
                log.append(payload.clone()).await?;
            }
            Ok::<(), rustmq_common::RustMqError>(())
        }));
    }

    for h in handles {
        h.await.expect("benchmark worker panicked")?;
    }
    log.sync().await?;
    let elapsed = start.elapsed();

    let stats = log.stats();
    let secs = elapsed.as_secs_f64().max(1e-6);
    let ops_per_sec = (opts.records as f64) / secs;
    let total_payload_mib = ((opts.records * opts.payload_bytes) as f64) / (ByteSize::MIB as f64);
    let mib_per_sec = total_payload_mib / secs;
    let avg_batch = if stats.total_fsyncs > 0 {
        (opts.records as f64) / (stats.total_fsyncs as f64)
    } else {
        0.0
    };

    println!("=== RustMQ SegmentLog Storage Benchmark ===");
    println!("flush_policy   : {:?}", opts.flush_policy);
    println!("records        : {}", opts.records);
    println!("payload_bytes  : {}", opts.payload_bytes);
    println!("concurrency    : {}", workers);
    println!("elapsed        : {:.3}s", secs);
    println!("throughput     : {:.0} records/s ({:.2} MiB/s)", ops_per_sec, mib_per_sec);
    println!("total_fsyncs   : {} (avg {:.1} records/fsync)", stats.total_fsyncs, avg_batch);
    println!("segments       : {}", stats.segment_count);

    log.close().await?;
    Ok(())
}

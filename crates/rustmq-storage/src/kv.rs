use std::fs;
use std::ops::Bound;
use std::path::Path;

use redb::{Database, ReadableTable, TableDefinition};
use rustmq_common::{Result, RustMqError};

const TABLE_META_CLUSTER: TableDefinition<&[u8], &[u8]> = TableDefinition::new("meta_cluster");
const TABLE_RMQ_META: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rmq_meta");
const TABLE_RMQ_QUEUE_STATE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("rmq_queue_state");
const TABLE_ROCKET_META: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rocket_meta");
const TABLE_ROCKET_OFFSETS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rocket_offsets");

/// Compile-time isolated namespaces separating cluster metadata, RabbitMQ, and RocketMQ data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KvNamespace {
    MetaCluster,
    RabbitMqMeta,
    RabbitMqQueueState,
    RocketMqMeta,
    RocketMqOffsets,
}

impl KvNamespace {
    const ALL: [Self; 5] = [
        Self::MetaCluster,
        Self::RabbitMqMeta,
        Self::RabbitMqQueueState,
        Self::RocketMqMeta,
        Self::RocketMqOffsets,
    ];

    fn table_def(self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        match self {
            Self::MetaCluster => TABLE_META_CLUSTER,
            Self::RabbitMqMeta => TABLE_RMQ_META,
            Self::RabbitMqQueueState => TABLE_RMQ_QUEUE_STATE,
            Self::RocketMqMeta => TABLE_ROCKET_META,
            Self::RocketMqOffsets => TABLE_ROCKET_OFFSETS,
        }
    }
}

#[derive(Debug, Clone)]
pub enum KvBatchOp {
    Put {
        namespace: KvNamespace,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        namespace: KvNamespace,
        key: Vec<u8>,
    },
}

/// Abstract ACID KV engine trait so alternative backends (e.g. RocksDB) can be plugged in
/// without modifying protocol or core queue engines.
pub trait KvStore: Send + Sync {
    fn get(&self, ns: KvNamespace, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn put(&self, ns: KvNamespace, key: &[u8], value: &[u8]) -> Result<()>;
    fn delete(&self, ns: KvNamespace, key: &[u8]) -> Result<bool>;
    fn write_batch(&self, ops: &[KvBatchOp]) -> Result<()>;
    fn scan_prefix(&self, ns: KvNamespace, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
    fn range(&self, ns: KvNamespace, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
}

/// Pure-Rust ACID Copy-on-Write B-Tree KV store backed by `redb`.
pub struct RedbKvStore {
    db: Database,
}

impl RedbKvStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let db = Database::create(path).map_err(map_redb_err)?;

        // Ensure all namespace tables exist immediately so readers never hit TableDoesNotExist.
        let write_txn = db.begin_write().map_err(map_redb_err)?;
        for ns in KvNamespace::ALL {
            let _ = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        }
        write_txn.commit().map_err(map_redb_err)?;

        Ok(Self { db })
    }
}

impl KvStore for RedbKvStore {
    fn get(&self, ns: KvNamespace, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let read_txn = self.db.begin_read().map_err(map_redb_err)?;
        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        let value = table
            .get(key)
            .map_err(map_redb_err)?
            .map(|guard| guard.value().to_vec());
        Ok(value)
    }

    fn put(&self, ns: KvNamespace, key: &[u8], value: &[u8]) -> Result<()> {
        let write_txn = self.db.begin_write().map_err(map_redb_err)?;
        {
            let mut table = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
            table.insert(key, value).map_err(map_redb_err)?;
        }
        write_txn.commit().map_err(map_redb_err)?;
        Ok(())
    }

    fn delete(&self, ns: KvNamespace, key: &[u8]) -> Result<bool> {
        let write_txn = self.db.begin_write().map_err(map_redb_err)?;
        let existed = {
            let mut table = write_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
            table.remove(key).map_err(map_redb_err)?.is_some()
        };
        write_txn.commit().map_err(map_redb_err)?;
        Ok(existed)
    }

    fn write_batch(&self, ops: &[KvBatchOp]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let write_txn = self.db.begin_write().map_err(map_redb_err)?;
        for op in ops {
            match op {
                KvBatchOp::Put {
                    namespace,
                    key,
                    value,
                } => {
                    let mut table = write_txn
                        .open_table(namespace.table_def())
                        .map_err(map_redb_err)?;
                    table
                        .insert(key.as_slice(), value.as_slice())
                        .map_err(map_redb_err)?;
                }
                KvBatchOp::Delete { namespace, key } => {
                    let mut table = write_txn
                        .open_table(namespace.table_def())
                        .map_err(map_redb_err)?;
                    table.remove(key.as_slice()).map_err(map_redb_err)?;
                }
            }
        }
        write_txn.commit().map_err(map_redb_err)?;
        Ok(())
    }

    fn scan_prefix(&self, ns: KvNamespace, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let read_txn = self.db.begin_read().map_err(map_redb_err)?;
        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        let mut results = Vec::new();

        if prefix.is_empty() {
            for item in table.iter().map_err(map_redb_err)? {
                let (k, v) = item.map_err(map_redb_err)?;
                results.push((k.value().to_vec(), v.value().to_vec()));
            }
            return Ok(results);
        }

        let upper = next_prefix_bound(prefix);
        let range = match upper.as_deref() {
            Some(end) => table
                .range::<&[u8]>((Bound::Included(prefix), Bound::Excluded(end)))
                .map_err(map_redb_err)?,
            None => table
                .range::<&[u8]>((Bound::Included(prefix), Bound::Unbounded))
                .map_err(map_redb_err)?,
        };

        for item in range {
            let (k, v) = item.map_err(map_redb_err)?;
            results.push((k.value().to_vec(), v.value().to_vec()));
        }
        Ok(results)
    }

    fn range(&self, ns: KvNamespace, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let read_txn = self.db.begin_read().map_err(map_redb_err)?;
        let table = read_txn.open_table(ns.table_def()).map_err(map_redb_err)?;
        let mut results = Vec::new();
        for item in table
            .range::<&[u8]>((Bound::Included(start), Bound::Excluded(end)))
            .map_err(map_redb_err)?
        {
            let (k, v) = item.map_err(map_redb_err)?;
            results.push((k.value().to_vec(), v.value().to_vec()));
        }
        Ok(results)
    }
}

/// Computes the smallest byte slice strictly greater than every slice sharing `prefix`.
fn next_prefix_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

fn map_redb_err<E: std::fmt::Display>(err: E) -> RustMqError {
    RustMqError::Kv(err.to_string())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::{KvBatchOp, KvNamespace, KvStore, RedbKvStore};

    #[test]
    fn acid_crud_batch_and_domain_isolation() {
        let dir = tempdir().unwrap();
        let store = RedbKvStore::open(dir.path().join("meta.redb")).unwrap();

        // Same key stored in RabbitMQ and RocketMQ namespaces remains completely isolated.
        store
            .put(KvNamespace::RabbitMqMeta, b"orders", b"rmq-queue")
            .unwrap();
        store
            .put(KvNamespace::RocketMqMeta, b"orders", b"rocket-topic")
            .unwrap();

        assert_eq!(
            store.get(KvNamespace::RabbitMqMeta, b"orders").unwrap(),
            Some(b"rmq-queue".to_vec())
        );
        assert_eq!(
            store.get(KvNamespace::RocketMqMeta, b"orders").unwrap(),
            Some(b"rocket-topic".to_vec())
        );

        store
            .write_batch(&[
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpA/topic1/0".to_vec(),
                    value: b"100".to_vec(),
                },
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpA/topic1/1".to_vec(),
                    value: b"200".to_vec(),
                },
                KvBatchOp::Put {
                    namespace: KvNamespace::RocketMqOffsets,
                    key: b"grpB/topic1/0".to_vec(),
                    value: b"50".to_vec(),
                },
            ])
            .unwrap();

        let grp_a = store
            .scan_prefix(KvNamespace::RocketMqOffsets, b"grpA/")
            .unwrap();
        assert_eq!(grp_a.len(), 2);
        assert_eq!(grp_a[0].1, b"100");
        assert_eq!(grp_a[1].1, b"200");

        assert!(store.delete(KvNamespace::RabbitMqMeta, b"orders").unwrap());
        assert_eq!(
            store.get(KvNamespace::RabbitMqMeta, b"orders").unwrap(),
            None
        );
        // RocketMQ domain unaffected by RabbitMQ deletion.
        assert_eq!(
            store.get(KvNamespace::RocketMqMeta, b"orders").unwrap(),
            Some(b"rocket-topic".to_vec())
        );
    }
}

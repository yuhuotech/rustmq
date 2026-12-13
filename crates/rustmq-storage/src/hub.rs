use std::sync::Arc;

use rustmq_common::Result;
use rustmq_config::RustMqConfig;
use serde::Serialize;

use crate::kv::RedbKvStore;
use crate::segment_log::{SegmentLog, SegmentLogConfig, SegmentLogStats};

#[derive(Debug, Clone, Serialize)]
pub struct StorageHubStats {
    pub rabbitmq_log: Option<SegmentLogStats>,
    pub rocketmq_commit_log: Option<SegmentLogStats>,
}

/// Manages strictly isolated storage engines for cluster metadata, RabbitMQ, and RocketMQ.
pub struct StorageHub {
    meta_kv: Arc<RedbKvStore>,
    rabbitmq_log: Option<Arc<SegmentLog>>,
    rocketmq_commit_log: Option<Arc<SegmentLog>>,
}

impl StorageHub {
    pub fn open(cfg: &RustMqConfig) -> Result<Self> {
        let log_cfg = SegmentLogConfig::from_storage_config(&cfg.storage)?;

        let meta_kv = Arc::new(RedbKvStore::open_with_flush_policy(
            cfg.meta_dir().join("metadata.redb"),
            cfg.storage.flush_policy,
        )?);

        let rabbitmq_log = if cfg.rabbitmq.enabled {
            let log = SegmentLog::open(cfg.rabbitmq_data_dir().join("segments"), log_cfg.clone())?;
            Some(Arc::new(log))
        } else {
            None
        };

        let rocketmq_commit_log = if cfg.rocketmq.enabled {
            let log = SegmentLog::open(cfg.rocketmq_data_dir().join("commitlog"), log_cfg)?;
            Some(Arc::new(log))
        } else {
            None
        };

        Ok(Self {
            meta_kv,
            rabbitmq_log,
            rocketmq_commit_log,
        })
    }

    pub fn meta_kv(&self) -> Arc<RedbKvStore> {
        Arc::clone(&self.meta_kv)
    }

    pub fn rabbitmq_log(&self) -> Option<Arc<SegmentLog>> {
        self.rabbitmq_log.as_ref().map(Arc::clone)
    }

    pub fn rocketmq_commit_log(&self) -> Option<Arc<SegmentLog>> {
        self.rocketmq_commit_log.as_ref().map(Arc::clone)
    }

    pub fn stats(&self) -> StorageHubStats {
        StorageHubStats {
            rabbitmq_log: self.rabbitmq_log.as_ref().map(|l| l.stats()),
            rocketmq_commit_log: self.rocketmq_commit_log.as_ref().map(|l| l.stats()),
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        if let Some(log) = &self.rabbitmq_log {
            log.close().await?;
        }
        if let Some(log) = &self.rocketmq_commit_log {
            log.close().await?;
        }
        self.meta_kv.close().await?;
        Ok(())
    }
}

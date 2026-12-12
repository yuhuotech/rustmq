//! Unified Multi-Raft consensus, cluster replication, and cross-node transparent forwarding layer
//! for RustMQ.

pub mod group;
pub mod node;
pub mod storage;
pub mod transport;
pub mod types;

pub use group::StateMachineApplier;
pub use node::{BoxFuture, ClusterNode, ForwardHandler, InternalForwarder, fnv1a_shard};
pub use storage::MEMBERSHIP_KV_KEY;
pub use transport::RaftTlsConfig;
pub use types::{
    ClusterStatus, ConfigChangeEntry, LogEntry, LogEntryKind, METADATA_GROUP_ID, MembershipChange,
    PeerStatus, RaftGroupStatus, RaftMeta, RaftRole,
};

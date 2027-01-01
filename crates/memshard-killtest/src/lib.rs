//! MemShard kill-test harness library.
//!
//! Dry-run never constructs [`live::LiveCluster`]. Mutating cluster work lives
//! only behind [`cluster::ClusterApi`] and is refused by [`cluster::DryRunCluster`].

pub mod cleanup;
pub mod cluster;
pub mod config;
pub mod connect;
pub mod dry_run;
pub mod live;
pub mod ownership;
pub mod plan;
pub mod report;
pub mod run;
pub mod thresholds;
pub mod verdict;

pub use config::{Cli, Command, RunConfig};
pub use verdict::Verdict;

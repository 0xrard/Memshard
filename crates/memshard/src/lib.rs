//! MemShard control plane.
//!
//! Dry-run never constructs a live virtax client. Mutating work goes through
//! the audited [`memshard_killtest::cluster::ClusterApi`].

pub mod bench;
pub mod cli;
pub mod dry;
pub mod guest;
pub mod inflight;
pub mod measure;
pub mod ops;
pub mod refresh;
pub mod router;
pub mod state;

pub use cli::{Cli, Command};

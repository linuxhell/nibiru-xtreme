#![allow(unknown_lints, clippy::chunks_exact_to_as_chunks)]
#![forbid(unsafe_code)]

pub mod bittorrent;
pub mod diagnose;
pub mod ed2k;
pub mod engine;
pub mod logging;
pub mod metalink;
pub mod protocols;
pub mod rpc;
pub mod storage;
#[cfg(feature = "upnp")]
pub mod upnp;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

mod file_names;
mod lifetime;
mod telemetry;

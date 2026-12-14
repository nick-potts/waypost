pub mod direct;
pub mod local;
mod owners;
pub use owners::{Change, Changes, Node};

pub const ALPN: &[u8] = b"waypost/direct/1";

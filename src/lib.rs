pub mod direct;
mod owners;
pub mod readers;
pub use owners::{Change, Changes, Node, View};

pub const ALPN: &[u8] = b"waypost/direct/1";

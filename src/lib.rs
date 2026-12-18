pub mod direct;
mod owners;
mod wire;
pub use owners::{Change, Changes, Node};

pub const ALPN: &[u8] = b"waypost/direct/1";

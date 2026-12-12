pub mod direct;

#[cfg(feature = "replica")]
mod replica;
#[cfg(feature = "replica")]
pub use replica::{Change, Node};

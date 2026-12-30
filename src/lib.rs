mod connection;
mod distribution;
mod encoding;
pub mod kafka;
mod metrics;
pub mod scenario;
mod schedule;
pub mod schema;

use std::num::NonZeroUsize;

pub use connection::client;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const PAYMENTS: &str = include_str!("../scenarios/payments.json");

#[derive(Clone, Copy)]
pub enum Limit {
    Default,
    Count(NonZeroUsize),
    Continuous,
}

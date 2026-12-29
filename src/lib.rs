mod connection;
pub mod kafka;
pub mod scenario;
mod schedule;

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

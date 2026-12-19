#![forbid(unsafe_code)]
#![cfg(unix)]
#![doc = include_str!("../README.md")]

mod client;
mod connection;
mod error;
mod latest;
mod packet;
mod receipt;
mod request;
mod server;
#[cfg(feature = "udp")]
mod udp;
mod wire;

#[cfg(test)]
mod tests;

pub use client::{Client, ClientOptions, ClientOptionsError};
pub use connection::{Address, ListenAddress, UnixListenerOptions};
use error::WireFailure;
pub use error::{Cause, Rejection};
pub use latest::{LatestResults, LatestSender};
use parking_lot as lock;
pub use request::{AktorRetryOptions, Reply, Request};
pub use server::{ListenError, ServerOptions, listen};

pub use aktor::message::{
    RemoteDeliveryError as AktorDeliveryError, RemoteOutcome as AktorDeliveryOutcome,
};

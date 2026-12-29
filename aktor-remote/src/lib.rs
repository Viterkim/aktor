#![forbid(unsafe_code)]
#![deny(missing_debug_implementations)]
#![cfg(any(unix, windows))]
#![doc = include_str!("../README.md")]

mod client;
mod connection;
mod error;
mod latest;
mod packet;
mod request;
#[cfg(feature = "server")]
mod server;
mod udp;
mod wire;

#[cfg(all(test, feature = "server"))]
mod tests;

pub use client::{AktorClient, AktorClientOptions, AktorClientOptionsError};
pub use connection::AktorAddress;
#[cfg(feature = "server")]
pub use connection::{AktorListenAddress, AktorPeer};
use error::WireFailure;
pub use error::{AktorDeliveryError, AktorRefusal, AktorRemoteCause};
pub use latest::{AktorRemoteLatestResults, AktorRemoteLatestSender};
use parking_lot as lock;
pub use request::AktorRemoteRequest;
#[cfg(feature = "server")]
pub use server::{AktorClientFailure, AktorListenError, AktorListenOptions, listen};
pub use wire::{MAX_FRAME, MIN_FRAME};

pub use aktor::message::AktorDeliveryOutcome;

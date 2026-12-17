pub type CallLoss = (crate::delivery::RemoteOutcome, Option<crate::Delivery>);

pub mod latest;
pub mod mailbox;
pub mod submit;

mod impls;

#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
pub use impls::{channel, closed_channel};

use crate::group::watch;
use crate::lock::Mutex;
#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
use er::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub fn forward((outcome, receipt): crate::queue::CallLoss) -> crate::message::ForwardError {
    let id = receipt.as_ref().map(|receipt| receipt.0);
    let error = crate::delivery::RemoteDeliveryError {
        outcome,
        cause: crate::delivery::RemoteDeliveryCause::Local,
    };
    let reported = match receipt {
        Some(receipt) => (error, receipt.report()),
        None => er_new!(error).into(),
    };
    (reported, id)
}

pub struct HandleInner<M> {
    pub sender: mailbox::Sender<M>,
    pub(crate) jobs: Weak<crate::owner_tasks::External>,
    pub finished: watch::Receiver<bool>,
    pub admission: Arc<Admission>,
}

pub struct Mailbox<M> {
    pub receiver: mailbox::Receiver<M>,
    pub(crate) jobs: Arc<crate::owner_tasks::External>,
    pub admission: Arc<Admission>,
    pub finished: watch::Sender<bool>,
}

pub struct Admission {
    pub owner: std::sync::OnceLock<Arc<crate::owner_tasks::JobOwner>>,
    pub(crate) lost: std::sync::OnceLock<crate::Delivery>,
    pub(crate) terminal: std::sync::OnceLock<crate::Delivery>,
    #[cfg(aktor_dedicated)]
    actor: std::sync::OnceLock<Actor>,
    receiver_closed: std::sync::atomic::AtomicBool,
    close_mailbox: Box<dyn Fn() + Send + Sync>,
    state: Mutex<AdmissionState>,
    pub stop: crate::stopping::StopFlag,
}

#[cfg(aktor_dedicated)]
pub struct Actor {
    pub group: crate::AktorKillSwitch,
    pub name: String,
    pub runner: bool,
}

struct AdmissionState {
    refused: Option<crate::Delivery>,
    jobs: BTreeMap<usize, Arc<crate::owner_tasks::Shared>>,
    sessions: Vec<Weak<dyn Fn(Phase) -> bool + Send + Sync>>,
    prune_at: usize,
    #[cfg(not(target_family = "wasm"))]
    stopping_callbacks: Option<tokio::sync::mpsc::Receiver<std::io::Error>>,
}

#[derive(Clone, Copy)]
pub enum Phase {
    Running,
    Closing,
}

pub enum JobAdmission<F> {
    Queued,
    Closing(F),
}

#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    #[cfg(aktor_dedicated)]
    Runner,
}

pub(crate) struct JobPermit {
    admission: Arc<Admission>,
    id: usize,
}

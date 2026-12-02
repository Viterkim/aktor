pub type CallLoss = (crate::delivery::RemoteOutcome, Option<crate::Delivery>);

pub mod latest;
pub mod mailbox;
pub mod submit;

mod impls;

#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
pub use impls::{channel, closed_channel};

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
use er::*;
use parking_lot::ReentrantMutex;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{Arc, Weak},
};
use tokio::sync::watch;

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub fn forward((outcome, receipt): crate::queue::CallLoss) -> crate::message::ForwardError {
    let id = receipt.as_ref().map(|receipt| receipt.0);
    let error = crate::delivery::RemoteDeliveryError {
        outcome,
        cause: crate::delivery::RemoteDeliveryCause::Local,
    };
    let reported = match receipt {
        Some(receipt) => (error, receipt.report()),
        None => {
            let tree = er_new!(error);
            let text = crate::report::user_report(tree.er_snapshot());
            (tree.top, text)
        }
    };
    (reported, id)
}

pub struct HandleInner<M> {
    pub sender: mailbox::Sender<M>,
    pub(crate) jobs: Weak<crate::owner_tasks::External>,
    /// Turns `true` when the actor failed, and closes once it's gone.
    pub finished: watch::Receiver<bool>,
    pub admission: Arc<Admission>,
}

pub struct Mailbox<M> {
    pub receiver: mailbox::Receiver<M>,
    pub(crate) jobs: Arc<crate::owner_tasks::External>,
    pub admission: Arc<Admission>,
    /// Dropped once the owner let go of everything, `finished` on the handles waits for it.
    pub finished: watch::Sender<bool>,
}

pub struct Admission {
    pub(crate) lost: std::sync::OnceLock<crate::Delivery>,
    pub(crate) terminal: std::sync::OnceLock<crate::Delivery>,
    #[cfg(aktor_dedicated)]
    actor: std::sync::OnceLock<Actor>,
    permits: Arc<tokio::sync::Semaphore>,
    state: ReentrantMutex<RefCell<AdmissionState>>,
    changed: watch::Sender<()>,
}

#[cfg(aktor_dedicated)]
pub struct Actor {
    pub group: crate::AktorKillSwitch,
    pub name: String,
    pub runner: bool,
}

struct AdmissionState {
    refused: Option<crate::Delivery>,
    phase: Phase,
    jobs: BTreeMap<usize, Arc<crate::owner_tasks::Shared>>,
    sessions: Vec<Weak<dyn Fn(Phase) -> bool + Send + Sync>>,
    prune_at: usize,
    callbacks: std::collections::BTreeMap<usize, Box<dyn FnOnce() + Send>>,
    next_callback: usize,
    #[cfg(not(target_family = "wasm"))]
    stopping_callbacks: Option<tokio::sync::mpsc::Receiver<std::io::Error>>,
}

#[derive(Clone, Copy)]
pub enum Phase {
    Running,
    Closing,
}

pub enum JobAdmission {
    Queued,
    Closing,
}

/// Who hands a job in. Work from outside a runner is dropped once any member is closing, a
/// member's own work follows that member.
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

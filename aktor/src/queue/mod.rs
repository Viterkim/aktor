pub type CallLoss = (
    crate::delivery::AktorDeliveryOutcome,
    Option<crate::Delivery>,
);

pub mod latest;
pub mod mailbox;
pub mod submit;

mod impls;

pub use impls::channel;

use crate::group::watch;
use crate::lock::{Mutex, SetOnce};
#[cfg(aktor_remote)]
use er::*;
use slab::Slab;
use std::sync::{Arc, Weak};

#[cfg(aktor_remote)]
pub fn forward((outcome, receipt): crate::queue::CallLoss) -> crate::message::ForwardError {
    let id = receipt.as_ref().map(|receipt| receipt.0);
    let reported = match receipt {
        Some(receipt) => (outcome, receipt.report()),
        None => er_new!(outcome).into(),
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
    pub owner: SetOnce<Arc<crate::owner_tasks::JobOwner>>,
    pub(crate) lost: SetOnce<crate::Delivery>,
    pub(crate) terminal: SetOnce<crate::Delivery>,
    receiver_closed: std::sync::atomic::AtomicBool,
    state: Mutex<AdmissionState>,
    pub stop: crate::stopping::StopFlag<crate::stopping::SendCallback>,
    #[cfg(not(target_family = "wasm"))]
    called: crate::stopping::StopFlag<crate::stopping::SendCallback>,
}

struct AdmissionState {
    refused: Option<crate::Delivery>,
    jobs: Slab<Arc<crate::owner_tasks::Shared>>,
    jobs_over: bool,
    sessions: Vec<Weak<dyn Fn(Phase) + Send + Sync>>,
    prune_at: usize,
}

#[derive(Clone, Copy)]
pub enum Phase {
    Running,
    Closing,
    LeftBehind,
}

pub enum JobAdmission<F> {
    Queued,
    Closing(F),
}

#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    #[cfg(aktor_threads)]
    Runner,
}

pub(crate) struct JobPermit {
    admission: Arc<Admission>,
    id: usize,
}

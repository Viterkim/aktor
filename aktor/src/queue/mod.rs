pub mod latest;
pub mod mailbox;
pub mod submit;

mod impls;

pub use impls::channel;

use crate::Delivery;
use crate::delivery::AktorDeliveryOutcome;
use crate::group::watch;
use crate::lock::{Mutex, SetOnce};
use crate::owner_tasks::{External, JobOwner, Shared};
use crate::stopping::{SendCallback, StopFlag};
#[cfg(aktor_remote)]
use er::*;
use slab::Slab;
use std::sync::{Arc, Weak, atomic::AtomicBool};

pub type CallLoss = (AktorDeliveryOutcome, Option<Delivery>);

#[cfg(aktor_remote)]
pub fn forward((outcome, receipt): CallLoss) -> crate::message::ForwardError {
    let id = receipt.as_ref().map(|receipt| receipt.0);
    let reported = match receipt {
        Some(receipt) => (outcome, receipt.report()),
        None => er_new!(outcome).into(),
    };
    (reported, id)
}

pub struct HandleInner<M> {
    pub sender: mailbox::Sender<M>,
    pub(crate) jobs: Weak<External>,
    pub finished: watch::Receiver<bool>,
    pub admission: Arc<Admission>,
}

pub struct Mailbox<M> {
    pub receiver: mailbox::Receiver<M>,
    pub(crate) jobs: Arc<External>,
    pub admission: Arc<Admission>,
    pub finished: watch::Sender<bool>,
}

pub struct Admission {
    pub owner: SetOnce<Arc<JobOwner>>,
    pub(crate) lost: SetOnce<Delivery>,
    pub(crate) terminal: SetOnce<Delivery>,
    receiver_closed: AtomicBool,
    state: Mutex<AdmissionState>,
    pub stop: StopFlag<SendCallback>,
    #[cfg(not(target_family = "wasm"))]
    callbacks_finished: StopFlag<SendCallback>,
}

struct AdmissionState {
    refused: Option<Delivery>,
    jobs: Slab<Arc<Shared>>,
    jobs_closed: bool,
    sessions: Vec<Weak<dyn Fn(Phase) + Send + Sync>>,
    sessions_ended: usize,
}

#[derive(Clone, Copy)]
pub enum Phase {
    Running,
    Closing,
    Abandoned,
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

use crate::{AktorRefusal, AktorRemoteCause, WireFailure, lock::Mutex};
use er::*;
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Weak},
};
use tokio::sync::{OwnedSemaphorePermit, watch};

#[derive(Clone, Default)]
pub struct Sessions {
    entries: Arc<Mutex<HashMap<[u8; 16], Weak<Session>>>>,
}

struct Session {
    identity: [u8; 16],
    entries: Weak<Mutex<HashMap<[u8; 16], Weak<Session>>>>,
    generation: Mutex<Generation>,
    _slot: OwnedSemaphorePermit,
}
impl Drop for Session {
    fn drop(&mut self) {
        let Some(entries) = self.entries.upgrade() else {
            return;
        };
        let mut entries = entries.lock();
        if let Entry::Occupied(entry) = entries.entry(self.identity)
            && entry.get().strong_count() == 0
        {
            entry.remove();
        }
    }
}

struct Generation {
    number: u64,
    cancel: watch::Sender<bool>,
    running: watch::Receiver<()>,
}

pub enum Claimed {
    Running(Claim),
    Replaced,
    Expired,
}

pub struct Claim {
    pub session: [u8; 16],
    pub cancel: watch::Receiver<bool>,
    _record: Arc<Session>,
    _running: watch::Sender<()>,
}

#[derive(Er)]
pub enum ClaimSessionErr {
    Capacity,
    Identity,
    Generation { previous: u64, received: u64 },
}
impl ClaimSessionErr {
    pub fn rejection(&self) -> WireFailure {
        let (cause, refusal) = match *self {
            Self::Capacity => (AktorRemoteCause::Closed, AktorRefusal::ConnectionLimit),
            Self::Identity => (AktorRemoteCause::Closed, AktorRefusal::SessionIdentity),
            Self::Generation { previous, received } => (
                AktorRemoteCause::Protocol,
                AktorRefusal::SessionGeneration { previous, received },
            ),
        };

        WireFailure::refused(cause, refusal)
    }
}
impl Sessions {
    pub async fn claim(
        &self,
        identity: Option<[u8; 16]>,
        number: u64,
        slot: &mut Option<OwnedSemaphorePermit>,
    ) -> ErResult<Claimed, ClaimSessionErr> {
        let (identity, record) = match identity {
            Some(identity) => {
                let Some(record) = self.entries.lock().get(&identity).and_then(Weak::upgrade)
                else {
                    slot.as_ref().er(ClaimSessionErr::capacity)?;
                    return Ok(Claimed::Expired);
                };
                (identity, record)
            }
            None => {
                let slot = slot.take().er(ClaimSessionErr::capacity)?;
                let mut identity = [0; 16];
                getrandom::fill(&mut identity).er(ClaimSessionErr::identity)?;

                let record = Arc::new(Session {
                    identity,
                    entries: Arc::downgrade(&self.entries),
                    generation: Mutex::new(Generation {
                        number: 0,
                        cancel: watch::channel(false).0,
                        running: watch::channel(()).1,
                    }),
                    _slot: slot,
                });
                self.entries
                    .lock()
                    .insert(identity, Arc::downgrade(&record));
                (identity, record)
            }
        };
        drop(slot.take());

        let (cancel, cancelled) = watch::channel(false);
        let previous_cancel = {
            let mut generation = record.generation.lock();
            if number <= generation.number {
                er_bail!(ClaimSessionErr::generation(generation.number, number));
            }

            generation.number = number;
            std::mem::replace(&mut generation.cancel, cancel)
        };
        previous_cancel.send_replace(true);

        let running = loop {
            let mut previous = {
                let mut generation = record.generation.lock();
                if generation.number != number {
                    return Ok(Claimed::Replaced);
                }

                if generation.running.has_changed().is_err() {
                    let (running, receiver) = watch::channel(());
                    generation.running = receiver;
                    break running;
                }

                generation.running.clone()
            };

            let _ = previous.changed().await;
        };

        Ok(Claimed::Running(Claim {
            session: identity,
            cancel: cancelled,
            _record: record,
            _running: running,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Er)]
    struct NotRunning;
    fn running(claimed: Claimed) -> ErResult<Claim, NotRunning> {
        match claimed {
            Claimed::Running(claim) => Ok(claim),
            Claimed::Replaced | Claimed::Expired => er_bail!(()),
        }
    }

    #[tokio::test]
    async fn retired() -> ErTest {
        let sessions = Sessions::default();
        let capacity = Arc::new(tokio::sync::Semaphore::new(1));
        let mut slot = Some(capacity.try_acquire_owned().er_test()?);
        let claim = running(sessions.claim(None, 1, &mut slot).await?)?;
        drop(claim);

        assert!(sessions.entries.lock().is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn replacement_keeps_capacity_reserved() -> ErTest {
        let sessions = Sessions::default();
        let capacity = Arc::new(tokio::sync::Semaphore::new(1));
        let mut slot = Some(capacity.clone().try_acquire_owned().er_test()?);
        let mut first = running(sessions.claim(None, 1, &mut slot).await?)?;

        let mut next_slot = None;
        let replacement = sessions.claim(Some(first.session), 2, &mut next_slot);
        tokio::pin!(replacement);
        tokio::select! {
            biased;
            _ = &mut replacement => panic!("replacement finished before drop(first)"),
            cancelled = first.cancel.changed() => cancelled.unwrap(),
        }

        drop(first);
        assert_eq!(capacity.available_permits(), 0);
        let replacement = running(replacement.await?)?;
        assert_eq!(capacity.available_permits(), 0);
        drop(replacement);
        assert_eq!(capacity.available_permits(), 1);

        Ok(())
    }
}

use crate::{Cause, Rejection, lock::Mutex};
use er::*;
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};
use tokio::sync::{OwnedSemaphorePermit, watch};

#[derive(Default)]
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
        if let std::collections::hash_map::Entry::Occupied(entry) = entries.entry(self.identity)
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
    /// A newer connection came while this one waited for its turn.
    Replaced,
    Expired,
}

pub struct Claim {
    pub session: [u8; 16],
    pub cancel: watch::Receiver<bool>,
    _record: Arc<Session>,
    _life: watch::Sender<()>,
}

#[derive(Er)]
pub enum ClaimSessionErr {
    Capacity,
    Identity,
    Generation { previous: u64, received: u64 },
}
impl ClaimSessionErr {
    pub fn reason(&self) -> Rejection {
        match *self {
            Self::Capacity => Rejection::ConnectionLimit,
            Self::Identity => Rejection::SessionIdentity,
            Self::Generation { previous, received } => {
                Rejection::SessionGeneration { previous, received }
            }
        }
    }

    pub fn cause(&self) -> Cause {
        match self {
            Self::Capacity | Self::Identity => Cause::Closed,
            Self::Generation { .. } => Cause::Protocol,
        }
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

        let previous = {
            let mut generation = record.generation.lock();
            if number <= generation.number {
                er_bail!(ClaimSessionErr::generation(generation.number, number));
            }

            generation.number = number;
            std::mem::replace(&mut generation.cancel, cancel)
        };
        previous.send_replace(true);

        let life = loop {
            let mut running = {
                let mut generation = record.generation.lock();
                if generation.number != number {
                    return Ok(Claimed::Replaced);
                }

                if generation.running.has_changed().is_err() {
                    let (life, running) = watch::channel(());
                    generation.running = running;

                    break life;
                }

                generation.running.clone()
            };

            let _ = running.changed().await;
        };

        Ok(Claimed::Running(Claim {
            session: identity,
            cancel: cancelled,
            _record: record,
            _life: life,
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
        let mut slot = Some(capacity.clone().try_acquire_owned().er_test()?);
        let claim = running(sessions.claim(None, 1, &mut slot).await?)?;
        let session = claim.session;
        drop(claim);

        assert!(sessions.entries.lock().is_empty());

        let mut slot = Some(capacity.try_acquire_owned().er_test()?);
        er_assert_err!(
            sessions.claim(Some(session), 2, &mut None).await,
            ClaimSessionErr::Capacity
        );

        assert!(matches!(
            sessions.claim(Some(session), 2, &mut slot).await?,
            Claimed::Expired
        ));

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
            _ = &mut replacement => panic!("replacement took over before retirement"),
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

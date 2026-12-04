use crate::{
    connection::BufferedStream,
    wire::{self, Message},
};
use aktor::FailureId;
use er::*;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::time::timeout;

pub struct Confirmation {
    runtime: tokio::runtime::Handle,
    exchange: Pin<Box<dyn Future<Output = ()> + Send>>,
}
impl Confirmation {
    pub fn send(self) {
        self.runtime.spawn(self.exchange);
    }
}
pub type Pending = Mutex<Option<Confirmation>>;

pub fn confirm(
    mut stream: BufferedStream,
    id: FailureId,
    limit: usize,
    budget: Duration,
) -> Confirmation {
    let exchange = Box::pin(async move {
        let exchange = async {
            wire::write(&mut stream, Message::DeliveryReceived(id), limit)
                .await
                .ok()?;
            wire::FrameReader::default()
                .read(&mut stream, limit)
                .await
                .ok()
        };
        // The caller already has the owner's report if the connection dies during confirmation.
        let _ = timeout(budget, exchange).await;
    });
    Confirmation {
        runtime: tokio::runtime::Handle::current(),
        exchange,
    }
}

#[derive(Clone, Default)]
pub(crate) struct Readers(Arc<parking_lot::Mutex<tokio::task::JoinSet<()>>>);
impl Readers {
    pub fn spawn(&self, budget: Duration, reader: impl Future<Output = ()> + Send + 'static) {
        let mut readers = self.0.lock();
        while readers.try_join_next().is_some() {}
        readers.spawn(async move {
            tokio::select! {
                () = reader => {},
                () = tokio::time::sleep(budget) => {},
            }
        });
    }

    pub async fn finish(&self, remaining: Duration) {
        let mut readers = core::mem::take(&mut *self.0.lock());
        let until = tokio::time::sleep(remaining);
        tokio::pin!(until);
        while !readers.is_empty() {
            tokio::select! {
                _ = readers.join_next() => {},
                () = &mut until => {
                    readers.shutdown().await;
                    break;
                }
            }
        }
    }
}
pub async fn listen(
    mut stream: BufferedStream,
    receipt: Option<FailureId>,
    call_id: u64,
    limit: usize,
    detached: impl FnOnce(),
) -> ErResult<(), wire::WriteFrameErr> {
    let frames = wire::FrameReader::default();
    loop {
        match frames.read(&mut stream, limit).await {
            Ok(Message::DeliveryReceived(id)) if Some(id) == receipt => {
                return wire::write(&mut stream, Message::DeliveryReceived(id), limit).await;
            }
            Ok(Message::Detach { id }) if id == call_id => {
                detached();
                return wire::write(&mut stream, Message::Detach { id }, limit).await;
            }
            Ok(Message::Update { .. }) => continue,
            _ => return Ok(()),
        }
    }
}

#[derive(Default)]
pub struct Receipt {
    pub pending: Arc<Pending>,
}

impl Receipt {
    pub fn poll<O>(
        &mut self,
        cx: &mut Context<'_>,
        answer: impl FnOnce(&mut Context<'_>) -> Poll<Result<O, (crate::AktorDeliveryError, String)>>,
    ) -> Poll<Result<O, (crate::AktorDeliveryError, String)>> {
        let result = ready!(answer(cx));
        if result.is_err()
            && let Some(confirmation) = self.pending.lock().unwrap().take()
        {
            confirmation.send();
        }
        Poll::Ready(result)
    }
}

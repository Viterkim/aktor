use crate::{
    Cause,
    connection::BufferedStream,
    lock::Mutex,
    wire::{self, Message},
};
use er::*;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::io::AsyncBufReadExt;

#[derive(Clone, Default)]
pub(crate) struct Readers(Arc<Mutex<tokio::task::JoinSet<()>>>);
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

#[derive(Er)]
pub struct DetachErr {
    pub cause: Cause,
}
pub async fn listen(
    mut stream: BufferedStream,
    call_id: u64,
    limit: usize,
    detached: impl FnOnce(),
) -> ErResult<(), DetachErr> {
    if stream.fill_buf().await.er(Cause::Connection)?.is_empty() {
        return Ok(());
    }

    let message = wire::FrameReader::default()
        .read(&mut stream, limit)
        .await
        .er_with(|err| err.cause)?;

    if !matches!(message, Message::Detach { id } if id == call_id) {
        er_bail!(Cause::Protocol);
    }

    detached();
    wire::write(&mut stream, Message::Detach { id: call_id }, limit)
        .await
        .er_with(|err| err.cause)
}

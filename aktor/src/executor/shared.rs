use core::{
    future::{Future, poll_fn},
    pin::Pin,
};
use er::*;
use parking_lot::Mutex;

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Er)]
pub(crate) enum SharedErr {
    Start,
    Stopped,
}

pub(crate) fn spawn(work: Work) -> ErResult<(), SharedErr> {
    use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
    use tokio::sync::mpsc;

    static SHARED: Mutex<Option<mpsc::UnboundedSender<Work>>> = Mutex::new(None);

    let mut shared = SHARED.lock();

    if let Some(sender) = &*shared {
        if let Err(mpsc::error::SendError(_)) = sender.send(work) {
            er_bail!(SharedErr::stopped(), mpsc::error::SendError(()));
        }
        return Ok(());
    }

    let (sender, mut receiver) = mpsc::unbounded_channel::<Work>();

    crate::impls::spawn_thread(
        "aktor",
        Box::new(move || {
            super::aktor_block_on(async move {
                let mut running = FuturesUnordered::new();

                poll_fn(|cx| {
                    while let core::task::Poll::Ready(Some(work)) = receiver.poll_recv(cx) {
                        let mut work = crate::panic::Caught::new(work);
                        running.push(poll_fn(move |cx| {
                            super::poll_job(cx.waker(), || work.poll_unpin(cx))
                        }));
                    }

                    while let core::task::Poll::Ready(Some(finished)) =
                        super::poll_set(cx.waker(), || running.poll_next_unpin(cx))
                    {
                        if let Err(payload) = finished {
                            crate::panic::dispose_secondary(payload);
                        }
                    }

                    core::task::Poll::<()>::Pending
                })
                .await
            })
        }),
    )
    .er(SharedErr::start)?;

    let sent = sender.send(work);

    *shared = Some(sender);
    if let Err(mpsc::error::SendError(_)) = sent {
        er_bail!(SharedErr::stopped(), mpsc::error::SendError(()));
    }
    Ok(())
}

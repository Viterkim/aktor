use super::{
    event_loop::EventLoop,
    running::{Outcome, Running},
    *,
};
use wasm_bindgen_futures::spawn_local;

pub fn task(running: Running, body: LocalFuture<'static, Returned>) -> Launcher {
    #[cfg(aktor_browser_threads)]
    {
        crate::panic::listen();
        crate::threads::track_local_work(running.work());
    }

    Box::new(move || {
        if running.work().owner_closed() {
            let mut outcome = Outcome::unstarted();
            outcome.drop_catching(body);
            return running.finish(outcome);
        }

        spawn_local(async move {
            let outcome = EventLoop::new(running.work().clone(), body).run().await;
            running.finish(outcome);
        });
    })
}

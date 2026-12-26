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
        crate::threads::lives_here(running.work());
    }

    Box::new(move || {
        if running.work().is_too_late() {
            let mut outcome = Outcome::unstarted();
            outcome.drops(body);
            return running.finish(outcome);
        }

        spawn_local(async move {
            let outcome = EventLoop::new(running.work().clone(), body).run().await;
            running.finish(outcome);
        });
    })
}

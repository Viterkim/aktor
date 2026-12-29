use super::*;
use std::time::Duration;

struct PendingInput(Box<dyn Fn() + Send>);
impl Drop for PendingInput {
    fn drop(&mut self) {
        (self.0)();
    }
}

#[test]
fn discard_input() {
    for fail in [true, false] {
        let shared = Arc::new(Shared::new(Duration::from_secs(1)));
        let session = shared.clone();

        shared.send(PendingInput(Box::new(move || {
            assert!(session.slot.try_lock().is_some())
        })));

        if fail {
            shared.fail(er_new!((
                AktorDeliveryOutcome::NeverRan,
                AktorRemoteCause::Closed,
                "driver stopped"
            )));
        } else {
            shared.publish(1, Ok(()));
        }
    }
}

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
        let shared = Arc::new(Shared::new(&Default::default(), Duration::from_secs(1)));
        let inputs = Inputs {
            shared: shared.clone(),
        };
        let session = shared.clone();

        inputs.send(PendingInput(Box::new(move || {
            assert!(session.slot.try_lock().is_some())
        })));

        if fail {
            shared.fail(er_new!((
                AktorDeliveryOutcome::NotAdmitted,
                Cause::Closed,
                "driver stopped"
            )));
        } else {
            shared.publish(1, Ok(()));
        }
    }
}

#[derive(Er)]
struct DecoderErr(#[er(fmt_skip)] Arc<Shared<(), ()>>);
impl Drop for DecoderErr {
    fn drop(&mut self) {
        assert!(self.0.slot.try_lock().is_some());
    }
}

#[tokio::test]
async fn take_failure() {
    for terminal in [false, true] {
        let receipt = Default::default();
        let shared = Arc::new(Shared::new(&receipt, Duration::from_secs(1)));
        let mut results = LatestResults {
            shared: shared.clone(),
            receipt,
            driver: None,
        };
        let cause = DataError::new(DecoderErr(shared.clone()));
        let error = er_new!(
            (
                AktorDeliveryOutcome::OutcomeUnknown,
                Cause::Codec,
                "decode latest reply"
            ),
            cause.into_parts()
        );

        if terminal {
            shared.fail(error);
        } else {
            Inputs {
                shared: shared.clone(),
            }
            .send(());
            shared.publish(1, Err(error));
        }

        assert!(results.next().await.unwrap().is_err());
    }
}

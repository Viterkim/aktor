use std::time::Duration;

/// `timeout` polls once more when the time is up, so with that one a lost wakeup only looks slow.
pub async fn soon<F: Future>(missing: &str, coming: F) -> F::Output {
    tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_secs(10)) => panic!("{missing}"),
        output = coming => output,
    }
}

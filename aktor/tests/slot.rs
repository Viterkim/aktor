use aktor::*;

#[cfg(all(feature = "std", not(target_family = "wasm")))]
#[test]
fn shared_bell() {
    use std::{sync::mpsc, thread, time::Duration};

    let limit = Duration::from_secs(5);
    let mut bell = AktorBell::new();
    let (mut wanted, mut wanted_in) = aktor_latest_with(&bell);
    let (mut frames, mut frames_in) = aktor_latest_with(&bell);

    wanted.send("camera");
    assert_eq!(bell.wait_for(limit), AktorRang::Yes);
    assert_eq!(wanted_in.take(), Some("camera"));

    drop(wanted);
    assert_eq!(bell.wait_for(limit), AktorRang::Yes);
    assert!(wanted_in.is_finished());

    let (woken, reader) = mpsc::channel();
    thread::spawn(move || woken.send((bell.wait(), frames_in.take())));
    thread::sleep(Duration::from_millis(5));

    frames.change(|count| *count.get_or_insert(0) += 1);
    let woke = reader.recv_timeout(limit);
    assert_eq!(
        woke,
        Ok((true, Some(1))),
        "reader did not receive the frame update"
    );
}

#[test]
fn writer_retains_old_settings() {
    let (mut writer, mut settings) = aktor_audio_settings();
    let old = std::sync::Arc::new(1);

    writer.send(old.clone());
    settings.borrow();
    writer.send(std::sync::Arc::new(2));
    settings.borrow();

    assert_eq!(std::sync::Arc::strong_count(&old), 2);
}

#[test]
fn samples_wrap() {
    let (mut writer, mut reader) = aktor_samples(4, 1, &AktorBell::new());
    let mut output = [0.0; 4];

    let _ = writer.push(&[1.0, 2.0, 3.0, 4.0]);
    let _ = reader.read(&mut output[..3]);
    assert_eq!(writer.push(&[5.0, 6.0, 7.0, 8.0]), [8.0]);

    let _ = reader.read(&mut output);
    assert_eq!(output, [4.0, 5.0, 6.0, 7.0]);
}

#[test]
fn samples_cut() {
    let (mut writer, mut reader) = aktor_samples(4, 1, &AktorBell::new());
    let _ = writer.push(&[1.0, 2.0]);
    writer.clear();
    let _ = writer.push(&[3.0]);

    let mut output = [0.0];
    assert!(reader.read(&mut output).cut);
    assert_eq!(output, [3.0]);
}

#[tokio::test]
async fn closed() {
    let (slot, mut newest) = aktor_latest::<()>();
    let (end, ()) = tokio::join!(biased; newest.next(), async { drop(slot) });

    assert_eq!(end, AktorWait::WriterGone);
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[tokio::test]
async fn bell_timeout() {
    let mut bell = AktorBell::new();
    let limit = std::time::Duration::from_millis(20);

    let start = std::time::Instant::now();
    assert_eq!(bell.next_for(limit).await, AktorRang::TimedOut);
    assert!(start.elapsed() >= limit);

    // The first park consumes this unpark immediately.
    std::thread::current().unpark();
    let start = std::time::Instant::now();
    assert_eq!(bell.wait_for(limit), AktorRang::TimedOut);
    assert!(start.elapsed() >= limit);
}

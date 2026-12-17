use aktor::*;

#[test]
fn replace_unread() {
    let (mut slot, _newest) = aktor_slot();
    slot.send(1);

    assert_eq!(slot.send(2), Some(1));
}

#[cfg(all(feature = "std", not(target_family = "wasm")))]
#[test]
fn shared_bell() {
    let mut bell = AktorBell::new();
    let (mut wanted, mut wanted_in) = aktor_slot_with(&bell);
    let (mut frames, mut frames_in) = aktor_slot_with(&bell);

    wanted.send("camera");
    assert!(bell.wait());
    assert_eq!(wanted_in.take(), Some("camera"));

    drop(wanted);
    assert!(bell.wait());
    assert!(wanted_in.is_finished());

    std::thread::scope(|threads| {
        threads.spawn(move || frames.change(|count| *count.get_or_insert(0) += 1));

        assert!(bell.wait());
        assert_eq!(frames_in.take(), Some(1));
    });
}

#[tokio::test]
async fn closed() {
    let (slot, mut newest) = aktor_slot::<()>();
    let (end, ()) = tokio::join!(biased; newest.next(), async { drop(slot) });

    assert_eq!(end, None);
}

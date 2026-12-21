use aktor::{Aktor, AktorKind, AktorMainSetup, AktorNew, AktorStuck, aktor, aktor_main};
use er::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static VISITS: AtomicUsize = AtomicUsize::new(0);

#[probe::trace]
#[aktor(crate = aktor)]
async fn outer(state: &mut u32) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[probe::trace]
async fn inner(state: &mut u32) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[cfg_attr(all(), probe::trace)]
async fn conditional<T: Send + 'static>(state: &mut u32, _: T) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[deprecated(note = "use fresh")]
async fn old(state: &mut u32) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[cfg_attr(all(), deprecated(note = "use fresh"))]
async fn old_generic<T: Send + 'static>(state: &mut u32, _: T) -> u32 {
    *state += 1;
    *state
}

#[cfg_attr(all(), aktor(crate = aktor))]
#[cfg(any())]
async fn absent(_: &Missing) -> Missing {
    missing()
}

#[aktor(crate = aktor)]
#[cfg(any())]
async fn also_absent(_: &Missing) -> Missing {
    missing()
}

#[aktor]
async fn hold(_: &mut u32, gate: std::sync::mpsc::Receiver<()>) {
    gate.recv().unwrap();
}

async fn counter() -> (
    Aktor<u32>,
    aktor::AktorMain<Aktor<u32>>,
    std::sync::mpsc::Sender<()>,
) {
    let (release, gate) = std::sync::mpsc::channel();
    let started = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "attribute probe".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || 0_u32),
                    end: (),
                },
                (),
            )
            .await
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });

    let app = started.await.unwrap();
    let handle = (*app).clone();
    drop(hold(&handle, gate).push());

    (handle, app, release)
}

#[test]
fn composition() -> ErTest {
    aktor::executor::block_on(async {
        macro_rules! check {
            ($function:ident $(, $input:expr)?) => {
                VISITS.store(0, Ordering::Relaxed);
                assert_eq!($function(&mut 0 $(, $input)?).await, 1);
                assert_eq!(VISITS.swap(0, Ordering::Relaxed), 1, "direct {}", stringify!($function));

                let (handle, group, release) = counter().await;
                let reply = $function(&handle $(, $input)?).push();
                assert_eq!(VISITS.load(Ordering::Relaxed), 0, "hook ran on submission");
                release.send(()).unwrap();
                assert_eq!(reply.await, 1);
                assert_eq!(VISITS.swap(0, Ordering::Relaxed), 1, "queued {}", stringify!($function));
                group.close_now().await.into_result().er_test()?;
            };
        }

        {
            assert_eq!(old(&mut 0).await, 1);

            let (handle, group, release) = counter().await;
            let reply = old_generic(&handle, ()).push();

            release.send(()).er_test()?;
            assert_eq!(reply.await, 1);
            group.close_now().await.into_result().er_test()?;
        }

        check!(outer);
        check!(inner);
        check!(conditional, ());

        ErTest::Ok(())
    })?;

    Ok(())
}

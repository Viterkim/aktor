use aktor::{Aktor, AktorKind, AktorMainSetup, AktorNew, AktorStuck, aktor, aktor_main};
use er::*;
use std::sync::Mutex;

static VISITS: Mutex<Vec<&str>> = Mutex::new(Vec::new());

fn visits() -> Vec<&'static str> {
    std::mem::take(&mut VISITS.lock().unwrap())
}

#[probe::trace]
#[aktor(crate = aktor)]
async fn outer(state: &mut u32) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[probe::trace]
fn inner(state: &mut u32) -> u32 {
    *state += 1;
    *state
}

#[aktor(crate = aktor)]
#[cfg_attr(all(), probe::trace)]
async fn conditional<T: Send + 'static>(state: &mut u32, _: T) -> u32 {
    *state += 1;
    *state
}

pub fn spawned(handle: &Aktor<u32>) {
    fn spawn(_: impl Future + Send + 'static) {}

    spawn(conditional(handle, "text").into_future());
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

#[aktor(crate = aktor)]
#[expect(non_snake_case, unused_variables)]
pub fn Loud(state: &mut u32, one: u32) -> u32 {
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

#[aktor(crate = aktor, worker)]
#[cfg(any())]
async fn absent_worker(_: &Missing, _: Missing) -> Missing {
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
                    kind: AktorKind::TokioThread {
                        stuck: AktorStuck::Cancel,
                    },
                    start: aktor::AktorStart::Ready(async || 0_u32),
                    end: (),
                },
                (),
            )
            .await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
        grace: std::time::Duration::from_secs(5),
        process: aktor::AktorProcess::KeepRunning,
    });

    let app = started.await.unwrap();
    let handle = (*app).clone();
    drop(hold(&handle, gate).push());

    (handle, app, release)
}

#[test]
fn composition() -> ErTest {
    aktor::aktor_block_on(async {
        macro_rules! check {
            ($function:ident $(, $input:expr)?) => {
                assert_eq!($function(&mut 0 $(, $input)?).await, 1);
                assert_eq!(visits(), [stringify!($function)]);

                let (handle, group, release) = counter().await;
                let reply = $function(&handle $(, $input)?).push();
                assert!(visits().is_empty(), "hook ran on submission");
                release.send(()).unwrap();
                assert_eq!(reply.await, 1);
                assert_eq!(visits(), [stringify!($function)]);
                group.close_now().await.er_test()?;
            };
        }

        {
            assert_eq!(old(&mut 0).await, 1);

            let (handle, group, release) = counter().await;
            let reply = old_generic(&handle, ()).push();

            release.send(()).er_test()?;
            assert_eq!(reply.await, 1);
            assert_eq!(old_generic::<()>::call(&handle, ()).await, 2);
            group.close_now().await.er_test()?;
        }

        check!(outer);
        check!(inner);
        check!(conditional, ());

        ErTest::Ok(())
    })?;

    Ok(())
}

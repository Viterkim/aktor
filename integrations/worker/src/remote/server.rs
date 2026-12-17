use super::*;
use crate::group::server::note_configured;

#[wasm_bindgen(inline_js = "
export function note_setup() {
    postMessage({ lifecycleEvent: 'setup' });
}

export function note_setup_failure() {
    postMessage({ lifecycleEvent: 'failing init' });
}

export function note_interval() {
    postMessage({ lifecycleEvent: 'interval' });
}

export function note_end() {
    postMessage({ lifecycleEvent: 'end' });
}
")]
extern "C" {
    fn note_setup();
    fn note_setup_failure();
    fn note_interval();
    fn note_end();
}

#[wasm_bindgen]
pub async fn start_setup_worker() -> Result<(), JsValue> {
    aktor_serve::<Counter>(|config| {
        note_setup();
        let start = async move || -> ErResult<_, CounterErr> {
            if config.setup_delay != 0 {
                note_configured();
            }

            gloo_timers::future::TimeoutFuture::new(config.setup_delay).await;

            if config.fail_start {
                note_setup_failure();
                er_bail!(CounterErr::setup_err(config.initial));
            }

            let state = Counter {
                value: Rc::new(Cell::new(config.initial)),
                before: 0,
                after: 0,
                interval: false,
            };

            Ok(AktorReady {
                state,
                ready: config.initial,
            })
        };

        AktorServe {
            start: aktor::AktorStart::TryOpened(start),
            end: move |counter: Counter| -> Result<(), (CounterErr, String)> {
                note_end();

                if counter.before != counter.after || config.fail_end {
                    er_bail!(CounterErr::close_err(counter.value.get()), std::fmt::Error);
                }

                Ok(())
            },
        }
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(
                Duration::from_millis(5),
                async |counter: &mut Counter| {
                    if !counter.interval {
                        counter.interval = true;
                        note_interval();
                    }
                },
            )],
            before_each: |counter: &mut Counter, _: AktorOperation| {
                counter.before += 1;
            },
            after_each: |counter: &mut Counter, _: AktorOperation| {
                counter.after += 1;
            },
        })
    })
    .await
    .er_report()?;

    Ok(())
}

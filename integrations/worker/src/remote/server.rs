use super::*;

#[wasm_bindgen(inline_js = "
export function note_configured() {
    postMessage({ lifecycleEvent: 'configured' });
}

export function note_setup() {
    postMessage({ lifecycleEvent: 'setup' });
}

export function note_setup_failure() {
    postMessage({ lifecycleEvent: 'failing init' });
}

export function note_interval() {
    postMessage({ lifecycleEvent: 'interval' });
}

export function note_interval_dropped() {
    postMessage({ lifecycleEvent: 'interval dropped' });
}

export function note_end() {
    postMessage({ lifecycleEvent: 'end' });
}
")]
extern "C" {
    pub fn note_configured();
    fn note_setup();
    fn note_setup_failure();
    fn note_interval();
    fn note_interval_dropped();
    fn note_end();
}

struct TellsWhenDropped;
impl Drop for TellsWhenDropped {
    fn drop(&mut self) {
        note_interval_dropped();
    }
}

async fn open(config: Config) -> ErResult<AktorOpened<Counter, u32>, CounterErr> {
    note_setup();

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
        turns: 0,
        interval: false,
        fail_end: config.fail_end,
    };

    Ok(AktorOpened {
        state,
        opened: config.initial,
    })
}

fn close(counter: Counter) -> ErResult<(), CounterErr> {
    note_end();

    if counter.before != counter.after || counter.fail_end {
        er_bail!(CounterErr::close_err(counter.value.get()), std::fmt::Error);
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn start_setup_worker() -> Result<(), JsValue> {
    let held = TellsWhenDropped;
    let counter = AktorServe {
        start: open,
        end: close,
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(5),
            async move |counter: &mut Counter| {
                let _held = &held;
                // There's one turn after the start and one after each call, so after more turns the clock ran this one.
                let woke_up = counter.turns > counter.after + 1;
                if woke_up && !counter.interval {
                    counter.interval = true;
                    note_interval();
                }
            },
        )],
        before_each: Some(Box::new(|counter: &mut Counter, _: AktorOperation| {
            counter.before += 1;
        })),
        after_each: Some(Box::new(|counter: &mut Counter, _: AktorOperation| {
            counter.after += 1;
        })),
        turn: Some(|counter| {
            counter.turns += 1;
            AktorNext::At(AktorInstant::now() + Duration::from_millis(1))
        }),
    });

    aktor_serve::<Counter>(counter).await.er_report()?;

    Ok(())
}

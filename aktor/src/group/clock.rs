use std::{
    ops::Add,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use wasm_bindgen::prelude::*;

// An AudioWorklet has no `performance` in Chrome and no `timeOrigin` in Firefox.
#[wasm_bindgen(inline_js = r#"
export function now() {
    const origin = globalThis.performance?.timeOrigin;
    return origin === undefined ? undefined : origin + performance.now();
}
export function date() { return Date.now(); }
"#)]
extern "C" {
    fn now() -> Option<f64>;
    fn date() -> f64;
}

/// From `Date` to our clock in ms, as the bits of an `f64`. The two are hours apart after the laptop slept, so a thread
/// that only has `Date` needs this from the others.
static FROM_DATE: AtomicU64 = AtomicU64::new(0);

fn millis() -> f64 {
    let date = date();
    let Some(now) = now() else {
        return date + f64::from_bits(FROM_DATE.load(Ordering::Relaxed));
    };

    FROM_DATE.store((now - date).to_bits(), Ordering::Relaxed);
    now
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Instant(Duration);
impl Instant {
    pub fn now() -> Self {
        Self(Duration::from_secs_f64(millis() / 1000.0))
    }

    #[cfg(aktor_browser_workers)]
    pub(crate) fn as_nanos(self) -> u128 {
        self.0.as_nanos()
    }

    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        self.0.checked_add(duration).map(Self)
    }

    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        self.0.checked_sub(duration).map(Self)
    }

    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }
}
impl Add<Duration> for Instant {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        Self(self.0 + duration)
    }
}

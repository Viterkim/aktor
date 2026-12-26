//! `thread::park_timeout` wakes up on Windows' 15.6 ms tick, an `Alarm` wakes up on time.
#![cfg(windows)]
#![deny(missing_debug_implementations)]

use std::{
    hint, io,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::null,
    sync::atomic::{AtomicBool, AtomicI32, Ordering},
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::{ERROR_INVALID_PARAMETER, WAIT_FAILED, WAIT_OBJECT_0},
    System::Threading::{
        CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, CreateEventW, CreateWaitableTimerExW, INFINITE,
        SetEvent, SetWaitableTimer, TIMER_ALL_ACCESS, WaitForMultipleObjects,
    },
};

/// Windows wakes these timers this often.
pub const TICK: Duration = Duration::from_micros(500);

/// When a `wait` ends without a ring.
#[derive(Clone, Copy, Debug)]
pub enum Until {
    Rung,
    /// Up to 0.7 ms late, and it sleeps all the way.
    About(Instant),
    /// It wakes on the tick before and stays awake for the rest, at most 0.5 ms. That's for pacing frames.
    Exactly(Instant),
}

/// For one thread that sleeps, everybody else can ring.
#[derive(Debug)]
pub struct Alarm {
    rang: OwnedHandle,
    timer: OwnedHandle,
    ringing: AtomicBool,
    /// Windows' error code, 0 while it works.
    broke: AtomicI32,
}
impl Alarm {
    /// `None` before Windows 10 1803, it doesn't have these timers.
    pub fn new() -> io::Result<Option<Self>> {
        // SAFETY: No pointers besides null, and it's checked before anybody owns it.
        let timer = unsafe {
            CreateWaitableTimerExW(
                null(),
                null(),
                CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
                TIMER_ALL_ACCESS,
            )
        };
        if timer.is_null() {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
                Ok(None)
            } else {
                Err(error)
            };
        }
        // SAFETY: It's new and nobody else owns it.
        let timer = unsafe { OwnedHandle::from_raw_handle(timer) };

        // SAFETY: Same as the timer.
        let rang = unsafe { CreateEventW(null(), 0, 0, null()) };
        if rang.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: It's new and nobody else owns it.
        let rang = unsafe { OwnedHandle::from_raw_handle(rang) };

        Ok(Some(Self {
            rang,
            timer,
            ringing: AtomicBool::new(false),
            broke: AtomicI32::new(0),
        }))
    }

    /// Ends the sleep, or the next one if nobody sleeps right now. False once the alarm is broken,
    /// then the next `wait` says why. A sound callback can call this.
    pub fn ring(&self) -> bool {
        if self.broke.load(Ordering::Acquire) != 0 {
            return false;
        }

        self.ringing.store(true, Ordering::Release);
        // SAFETY: `self` keeps the handle open.
        let rang = unsafe { SetEvent(self.rang.as_raw_handle()) } != 0;
        if !rang {
            self.breaks();
        }
        rang
    }

    /// Ends on a `ring()` too, also in the bit where it stays awake. Look at the clock to know which one it was.
    /// After an error it stays broken.
    pub fn wait(&self, until: Until) -> io::Result<()> {
        let broke = self.broke.load(Ordering::Acquire);
        if broke != 0 {
            return Err(io::Error::from_raw_os_error(broke));
        }

        match until {
            Until::Rung => self.sleep(None).map(drop),
            Until::About(until) => self.sleep(Some(until)).map(drop),
            Until::Exactly(until) => {
                let early = until
                    .checked_sub(TICK)
                    .filter(|early| *early > Instant::now());
                if early.is_some() && self.sleep(early)? {
                    return Ok(());
                }

                // Looks at `ringing` because a look at the event is a system call.
                while !self.ringing.swap(false, Ordering::Acquire) && Instant::now() < until {
                    hint::spin_loop();
                }
                Ok(())
            }
        }
    }

    fn sleep(&self, until: Option<Instant>) -> io::Result<bool> {
        let both = [self.rang.as_raw_handle(), self.timer.as_raw_handle()];
        let handles = match until {
            Some(until) => {
                // Negative counts from now, in steps of 100 ns.
                let left = until.saturating_duration_since(Instant::now());
                let steps = left.as_nanos().div_ceil(100).max(1);
                let due = -i64::try_from(steps).unwrap_or(i64::MAX);

                // SAFETY: `self` keeps the handle open and `due` lives through the call.
                let set = unsafe { SetWaitableTimer(both[1], &due, 0, None, null(), 0) };
                if set == 0 {
                    return Err(self.breaks());
                }
                2
            }
            None => 1,
        };

        // SAFETY: `handles` is at most the length of `both`, and `self` keeps them open.
        let woke = unsafe { WaitForMultipleObjects(handles, both.as_ptr(), 0, INFINITE) };
        if woke == WAIT_FAILED {
            return Err(self.breaks());
        }

        let rang = woke == WAIT_OBJECT_0;
        if rang {
            self.ringing.swap(false, Ordering::Acquire);
        }
        Ok(rang)
    }

    fn breaks(&self) -> io::Error {
        let error = io::Error::last_os_error();
        if let Some(code) = error.raw_os_error() {
            self.broke.store(code, Ordering::Release);
        }
        error
    }
}

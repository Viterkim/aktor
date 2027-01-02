//! A high resolution timer for Windows. Another thread can call `ring()` to end the wait early.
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
    Foundation::{ERROR_INVALID_PARAMETER, FILETIME, WAIT_FAILED, WAIT_OBJECT_0},
    System::Threading::{
        CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, CreateEventW, CreateWaitableTimerExW,
        GetCurrentThread, GetThreadTimes, INFINITE, SetEvent, SetWaitableTimer, TIMER_ALL_ACCESS,
        WaitForMultipleObjects,
    },
};

/// How early [`Until::Exactly`] switches from sleeping to spinning.
pub const TICK: Duration = Duration::from_micros(500);

/// CPU time used by the calling thread, including kernel time.
pub fn thread_cpu() -> Option<Duration> {
    let mut created = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();

    // SAFETY: The pseudo handle stays on this thread and each output has its own FILETIME.
    let ok = unsafe {
        GetThreadTimes(
            GetCurrentThread(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    if ok == 0 {
        return None;
    }

    let ticks =
        |time: FILETIME| (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
    Some(Duration::from_nanos((ticks(kernel) + ticks(user)) * 100))
}

/// How long to wait for [`Alarm::ring`].
#[derive(Clone, Copy, Debug)]
pub enum Until {
    Rung,
    /// Sleep until the deadline, typically up to 0.7 ms late.
    About(Instant),
    /// For pacing frames. Wake one tick early and spin for the last 0.5 ms.
    Exactly(Instant),
}

/// Only one thread can wait at a time. Any thread can ring the alarm.
#[derive(Debug)]
pub struct Alarm {
    rang: OwnedHandle,
    timer: OwnedHandle,
    ringing: AtomicBool,
    broke: AtomicI32,
}
impl Alarm {
    /// Creates an alarm. Returns `Ok(None)` on Windows versions before Windows 10 1803.
    pub fn new() -> io::Result<Option<Self>> {
        // SAFETY: Null selects the default security attributes and an unnamed timer.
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
        // SAFETY: CreateWaitableTimerExW returned a new, nonnull handle.
        let timer = unsafe { OwnedHandle::from_raw_handle(timer) };

        // SAFETY: Null selects the default security attributes and an unnamed event.
        let event = unsafe { CreateEventW(null(), 0, 0, null()) };
        if event.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: CreateEventW returned a new, nonnull handle.
        let event = unsafe { OwnedHandle::from_raw_handle(event) };

        Ok(Some(Self {
            rang: event,
            timer,
            ringing: AtomicBool::new(false),
            broke: AtomicI32::new(0),
        }))
    }

    /// Ends the current [`wait`](Self::wait) or the next one. You can call this from an audio callback.
    /// Returns `false` on failure and the next `wait` returns the error.
    pub fn ring(&self) -> bool {
        if self.broke.load(Ordering::Acquire) != 0 {
            return false;
        }

        self.ringing.store(true, Ordering::Release);
        // SAFETY: `self` keeps the handle open.
        let signaled = unsafe { SetEvent(self.rang.as_raw_handle()) } != 0;
        if !signaled {
            self.record_error();
        }
        signaled
    }

    /// Waits for the deadline or a `ring()`. Recheck the clock or your condition on wake.
    /// A ring during the spin in [`Until::Exactly`] can wake both this wait and the next.
    /// After an error every `wait` returns that error.
    pub fn wait(&self, until: Until) -> io::Result<()> {
        let code = self.broke.load(Ordering::Acquire);
        if code != 0 {
            return Err(io::Error::from_raw_os_error(code));
        }

        match until {
            Until::Rung => self.sleep(None).map(drop),
            Until::About(deadline) => self.sleep(Some(deadline)).map(drop),
            Until::Exactly(deadline) => {
                if let Some(spin_start) = deadline.checked_sub(TICK)
                    && spin_start > Instant::now()
                    && self.sleep(Some(spin_start))?
                {
                    return Ok(());
                }

                // Checking the event here would cost a system call on every spin.
                while !self.ringing.swap(false, Ordering::Acquire) && Instant::now() < deadline {
                    hint::spin_loop();
                }
                Ok(())
            }
        }
    }

    fn sleep(&self, deadline: Option<Instant>) -> io::Result<bool> {
        let handles = [self.rang.as_raw_handle(), self.timer.as_raw_handle()];
        let count = match deadline {
            Some(deadline) => {
                // Windows interprets negative due times as delays in units of 100 ns.
                let remaining = deadline.saturating_duration_since(Instant::now());
                let steps = remaining.as_nanos().div_ceil(100).max(1);
                let due = -i64::try_from(steps).unwrap_or(i64::MAX);

                // SAFETY: `self` keeps the handle open and `due` lives through the call.
                let set = unsafe { SetWaitableTimer(handles[1], &due, 0, None, null(), 0) };
                if set == 0 {
                    return Err(self.record_error());
                }
                2
            }
            None => 1,
        };

        // SAFETY: `count` is at most the length of `handles`, and `self` keeps them open.
        let result = unsafe { WaitForMultipleObjects(count, handles.as_ptr(), 0, INFINITE) };
        if result == WAIT_FAILED {
            return Err(self.record_error());
        }

        let signaled = result == WAIT_OBJECT_0;
        if signaled {
            self.ringing.swap(false, Ordering::Acquire);
        }
        Ok(signaled)
    }

    fn record_error(&self) -> io::Error {
        let error = io::Error::last_os_error();
        if let Some(code) = error.raw_os_error() {
            self.broke.store(code, Ordering::Release);
        }
        error
    }
}

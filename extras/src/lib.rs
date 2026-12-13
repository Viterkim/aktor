use er::*;
use std::time::Duration;

const ROUNDS: usize = 25;

pub fn measure<T, E>(
    cases: &[T],
    run: impl FnMut(&T, u32) -> ErResult<Duration, E>,
) -> ErResult<Vec<f64>, E> {
    measure_for(cases, Duration::from_millis(2), run)
}

pub fn measure_for<T, E>(
    cases: &[T],
    minimum: Duration,
    mut run: impl FnMut(&T, u32) -> ErResult<Duration, E>,
) -> ErResult<Vec<f64>, E> {
    let mut calls = vec![1; cases.len()];

    for (case, n) in cases.iter().zip(&mut calls) {
        run(case, 1)?;

        while run(case, *n)? < minimum {
            *n *= 2;
        }
    }

    let mut samples = vec![Vec::with_capacity(ROUNDS); cases.len()];

    for round in 0..ROUNDS {
        for offset in 0..cases.len() {
            let i = (round + offset) % cases.len();
            let elapsed = run(&cases[i], calls[i])?;
            samples[i].push(elapsed.as_nanos() as f64 / f64::from(calls[i]));
        }
    }

    Ok(samples
        .into_iter()
        .map(|mut times| {
            times.sort_by(f64::total_cmp);
            times[ROUNDS / 2]
        })
        .collect())
}

#[derive(Er)]
pub struct AffinityErr;
pub fn one_core() -> ErResult<(), AffinityErr> {
    #[cfg(target_os = "linux")]
    {
        use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};

        let allowed = sched_getaffinity(None).er(())?;
        let cpu = (0..CpuSet::MAX_CPU)
            .find(|&cpu| allowed.is_set(cpu))
            .er(())?;

        let mut set = CpuSet::new();
        set.set(cpu);
        sched_setaffinity(None, &set).er(())?;
    }

    Ok(())
}

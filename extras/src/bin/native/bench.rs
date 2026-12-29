use aktor_extras::measure;
use er::*;
use std::{
    collections::HashMap,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub struct Case<'a> {
    name: &'static str,
    run: Box<dyn Fn(u32) -> ErResult<(), CallErr> + 'a>,
}
impl<'a> Case<'a> {
    pub fn new(name: &'static str, run: impl Fn(u32) -> ErResult<(), CallErr> + 'a) -> Self {
        Self {
            name,
            run: Box::new(run),
        }
    }
}

pub type Counts = HashMap<String, u64>;

#[derive(Er)]
pub enum CountErr {
    #[er(default)]
    Run,
    Failed {
        code: Option<i32>,
    },
    Duplicate {
        name: String,
    },
}
pub fn counts() -> ErResult<Counts, CountErr> {
    if cfg!(feature = "count") {
        return Ok(Counts::new());
    }

    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "run",
            "--release",
            "--quiet",
            "--features",
            "count",
            "--bin",
            "native",
        ])
        .stderr(Stdio::inherit())
        .output()
        .er(())?;

    if !output.status.success() {
        er_bail!(CountErr::failed(output.status.code()));
    }

    let mut counts = Counts::new();

    for line in String::from_utf8(output.stdout).er(())?.lines() {
        let (name, count) = line.rsplit_once(' ').er(())?;
        let count = count.parse().er(())?;

        if counts.insert(name.to_owned(), count).is_some() {
            er_bail!(CountErr::duplicate(name));
        }
    }

    Ok(counts)
}

#[derive(Er)]
pub struct CallErr;
fn time(case: &Case, calls: u32) -> ErResult<Duration, CallErr> {
    let start = Instant::now();
    (case.run)(calls)?;
    Ok(start.elapsed())
}

#[derive(Er)]
pub struct TableErr {
    name: &'static str,
}
pub fn table(
    name: &'static str,
    cases: &[Case],
    allocations: Option<&Counts>,
) -> ErResult<(), TableErr> {
    let times = measure(cases, time).er(name)?;
    let mut rows: Vec<_> = cases.iter().zip(times).collect();
    rows.sort_by(|a, b| a.1.total_cmp(&b.1));

    println!("\n{name}\n");

    for (case, nanos) in rows {
        let label = case.name;

        if let Some(counts) = allocations {
            let count = *counts.get(label).er(label)?;
            let plural = if count == 1 { "" } else { "s" };
            let decimals = usize::from(nanos < 100.0);
            println!("{label:23} {nanos:7.decimals$} ns {count:5} allocation{plural}");
        } else {
            println!("{label:23} {:7.2} µs", nanos / 1000.0);
        }
    }

    Ok(())
}

pub fn compare(
    name: &'static str,
    cases: &[Case],
    allocations: &Counts,
    calls: u32,
) -> ErResult<(), TableErr> {
    if !cfg!(feature = "count") {
        return table(name, cases, Some(allocations));
    }

    for case in cases {
        (case.run)(calls).er(case.name)?;

        #[cfg(feature = "count")]
        count(case, calls).er(case.name)?;
    }

    Ok(())
}

#[cfg(feature = "count")]
fn count(case: &Case, calls: u32) -> ErResult<(), CallErr> {
    let mut result = Ok(());
    let usage = allocation_counter::measure(|| result = (case.run)(calls));
    result?;

    let calls = u64::from(calls);
    let count = (usage.count_total + calls / 2) / calls;
    println!("{} {count}", case.name);
    Ok(())
}

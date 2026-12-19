use aktor_checks::{
    browser::{self, Browser},
    server::Server,
};
use aktor_extras::measure_for;
use er::*;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

// Each thread's 2 MiB stack counts toward the 1 GiB cap on shared memory. Allocating past it aborts the page.
const THREAD_FLAGS: &str = "-C target-feature=+atomics,+bulk-memory,+mutable-globals \
    -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 \
    -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size \
    -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base";

#[derive(Er)]
#[er(fmt = "{hint}")]
struct SetupErr {
    hint: String,
}
fn prerequisites() -> ErResult<PathBuf, SetupErr> {
    let chromium =
        browser::executable().er("Install Chromium or set AKTOR_CHROMIUM to its executable")?;

    let mut lock = include_str!("../../workers/Cargo.lock").lines();
    let version = lock
        .find(|line| *line == "name = \"wasm-bindgen\"")
        .and_then(|_| lock.next())
        .and_then(|line| line.split('"').nth(1))
        .er("Missing wasm-bindgen version in workers/Cargo.lock")?;
    let install = format!("Run `cargo install wasm-bindgen-cli --version {version} --locked`");
    let bindgen = Command::new("wasm-bindgen")
        .arg("--version")
        .output()
        .er(&install)?;

    if !bindgen.status.success()
        || String::from_utf8_lossy(&bindgen.stdout)
            .split_whitespace()
            .nth(1)
            != Some(version)
    {
        er_bail!(install);
    }

    Ok(chromium)
}

#[derive(Er)]
struct BuildErr {
    command: String,
}
fn build(command: &mut Command) -> ErResult<(), BuildErr> {
    let name = command.get_program().to_string_lossy().into_owned();

    if !command.status().er(&name)?.success() {
        er_bail!(&name);
    }

    Ok(())
}

#[derive(Er)]
struct PageErr;
fn page(web: &Path) -> ErResult<(), PageErr> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("workers");

    for file in ["index.html", "worker.js"] {
        fs::copy(root.join("web").join(file), web.join(file)).er(())?;
    }

    for module in ["page", "worker", "shared"] {
        let target = root.join("target").join(module);
        let mut cargo = Command::new(env!("CARGO"));
        cargo
            .current_dir(&root)
            .args([
                "build",
                "--release",
                "--locked",
                "--no-default-features",
                "--features",
                module,
                "--target",
                "wasm32-unknown-unknown",
                "--target-dir",
            ])
            .arg(&target);

        if module == "shared" {
            cargo
                .env("RUSTC_BOOTSTRAP", "1")
                .env("RUSTFLAGS", THREAD_FLAGS)
                .arg("-Zbuild-std=std,panic_abort");
        }

        build(&mut cargo).er(())?;
        build(
            Command::new("wasm-bindgen")
                .arg(target.join("wasm32-unknown-unknown/release/aktor_workers.wasm"))
                .args(["--target", "web", "--out-dir"])
                .arg(web.join(module)),
        )
        .er(())?;
    }

    Ok(())
}

#[derive(Er)]
struct WorkerErr {
    name: String,
    input: String,
}
fn table(browser: &mut Browser, input: &str) -> ErResult<(), WorkerErr> {
    let mut names = vec!["Shared Wasm thread", "AktorData", "Gloo", "Yew", "Leptos"];
    if input != "10,485 records" {
        names.push("Leptos transferable");
    }

    let times = measure_for(&names, Duration::from_millis(50), |&name, calls| {
        let result = browser
            .evaluate(&format!("round('{name}', '{input}', {calls})"))
            .er((name, input))?;
        let millis = result.as_f64().er((name, input))?;

        Ok(Duration::from_secs_f64(millis / 1000.0))
    })?;

    let mut rows: Vec<_> = names.into_iter().zip(times).collect();
    rows.sort_by(|a, b| a.1.total_cmp(&b.1));

    println!("\n{input}\n");

    for (name, nanos) in rows {
        if input == "8 bytes" {
            println!("{name:21} {:9.0} µs", nanos / 1000.0);
        } else {
            println!("{name:21} {:9.3} ms", nanos / 1e6);
        }
    }

    Ok(())
}

fn main() -> ErMain {
    let chromium = prerequisites().er(())?;
    let web = tempfile::tempdir().er(())?;
    page(web.path()).er(())?;

    let server = Server::isolated(web.path(), web.path()).er(())?;
    let mut browser = Browser::start(&chromium).er(())?;
    browser.navigate(&server.url()).er(())?;

    for input in ["1 MiB bytes", "10,485 records", "8 bytes"] {
        table(&mut browser, input).er(())?;
    }

    browser.evaluate("shutdown()").er(())?;
    Ok(())
}

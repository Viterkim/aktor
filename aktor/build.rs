use std::env;

fn main() -> Result<(), env::VarError> {
    println!("cargo::rerun-if-changed=build.rs");
    let os = env::var("CARGO_CFG_TARGET_OS")?;
    let wasm = env::var("CARGO_CFG_TARGET_FAMILY")
        .is_ok_and(|families| families.split(',').any(|family| family == "wasm"));
    let feature = |name| env::var_os(format!("CARGO_FEATURE_{name}")).is_some();

    let tokio = !wasm && feature("TOKIO");
    let std_thread = !wasm && feature("STD_THREAD");
    let dedicated = tokio || std_thread;
    let task = tokio || feature("BEVY");
    let native_slots = !wasm && feature("STD");
    let remote = !wasm && feature("REMOTE");
    let remote_server = remote && feature("REMOTE_SERVER");
    let remote_client = remote && !remote_server;

    let browser_target = wasm && os == "unknown";
    let browser_local = browser_target && feature("BROWSER_LOCAL");
    let worker_page = browser_target && feature("WEB_WORKERS");
    let worker_server = browser_target && feature("WEB_WORKER_SERVER");
    let browser_workers = worker_page || worker_server;
    let browser = browser_local || browser_workers;
    let worker_registration = feature("WEB_WORKER_RUNTIME");
    let browser_threads = browser_target && feature("BROWSER_THREADS");
    let atomics = env::var("CARGO_CFG_TARGET_FEATURE")
        .is_ok_and(|features| features.split(',').any(|feature| feature == "atomics"));

    if worker_page && worker_server {
        println!(
            "cargo::error=Build the page with `web_workers` and the worker with `web_worker_server` in separate Cargo invocations. Disable default features if they enable the other role."
        );
    }

    if browser_target && worker_registration && !browser_workers {
        println!(
            "cargo::error=Choose `web_workers` for the page or `web_worker_server` for the worker."
        );
    }

    let cfg = |name: &str, enabled: bool| {
        println!("cargo::rustc-check-cfg=cfg({name})");
        if enabled {
            println!("cargo::rustc-cfg={name}");
        }
    };

    cfg("aktor_tokio", tokio);
    cfg("aktor_std_thread", std_thread);
    cfg("aktor_dedicated", dedicated);
    // Actors with a thread for themselves, on desktop and on a browser's shared memory.
    cfg("aktor_threads", dedicated || browser_threads);
    cfg("aktor_task", task);
    cfg("aktor_remote", remote);
    cfg("aktor_remote_server", remote_server);
    cfg("aktor_remote_client", remote_client);
    cfg("aktor_worker_registration", worker_registration);
    cfg("aktor_worker_page", worker_page);
    cfg("aktor_worker_server", worker_server);
    cfg("aktor_calls_only", worker_page || remote_client);
    cfg("aktor_browser_workers", browser_workers);
    cfg("aktor_browser_local", browser_local);
    cfg("aktor_browser_threads", browser_threads);
    cfg("aktor_browser", browser);

    cfg("aktor_shared_group", dedicated || browser);
    cfg("aktor_works", dedicated || browser_local);
    cfg("aktor_cross_core", feature("EMBASSY_CROSS_CORE"));
    cfg("aktor_native_slots", native_slots);
    cfg(
        "aktor_instant",
        browser || native_slots || feature("EMBASSY"),
    );
    cfg(
        "aktor_atomic_slots",
        native_slots || (browser_threads && atomics),
    );
    cfg(
        "aktor_main_turn",
        dedicated || task || browser_workers || browser_threads,
    );
    cfg(
        "aktor_stopping",
        dedicated || task || (feature("LOCAL") && feature("STD")),
    );

    if wasm && os != "unknown" {
        println!(
            "cargo::error=aktor does not support non-browser Wasm targets. Use wasm32-unknown-unknown for browser builds."
        );
    }

    if browser_target && !browser {
        if feature("TOKIO") {
            println!(
                "cargo::error=aktor's `tokio` feature has nothing to run on wasm32-unknown-unknown. Enable `browser_local`, `web_workers` for the page or `web_worker_server` for the worker."
            );
        }

        if feature("STD_THREAD") {
            println!(
                "cargo::error=aktor's `std_thread` feature has nothing to run on wasm32-unknown-unknown, StdThread is native only. Leave it out of the page build."
            );
        }
    }

    if env::var_os("CARGO_CFG_AKTOR_SERVE").is_some() {
        println!(
            "cargo::error=Remove --cfg aktor_serve. Use Cargo features to select which modules to compile in each worker."
        );
    }

    Ok(())
}

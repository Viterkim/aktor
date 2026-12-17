use std::env;

fn main() -> Result<(), env::VarError> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(aktor_host_producer)");
    let os = env::var("CARGO_CFG_TARGET_OS")?;
    let wasm = env::var("CARGO_CFG_TARGET_FAMILY")
        .is_ok_and(|families| families.split(',').any(|family| family == "wasm"));
    let feature = |name| env::var_os(format!("CARGO_FEATURE_{name}")).is_some();

    let dedicated = !wasm && (feature("TOKIO") || feature("STD_THREAD"));
    let browser =
        wasm && os == "unknown" && (feature("BROWSER_LOCAL") || feature("WASM_BROWSER_WORKERS"));

    println!("cargo::rustc-check-cfg=cfg(aktor_shared_group)");
    if dedicated || browser {
        println!("cargo::rustc-cfg=aktor_shared_group");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_cross_core)");
    let atomics = env::var("CARGO_CFG_TARGET_FEATURE")
        .is_ok_and(|features| features.split(',').any(|feature| feature == "atomics"));
    let browser_threads = wasm && atomics && feature("WASM_THREADS");
    if feature("EMBASSY_CROSS_CORE") || browser_threads {
        println!("cargo::rustc-cfg=aktor_cross_core");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_browser_threads)");
    if browser_threads {
        println!("cargo::rustc-cfg=aktor_browser_threads");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_native_slots)");
    println!("cargo::rustc-check-cfg=cfg(aktor_atomic_slots)");
    let native_slots = !wasm && feature("STD");
    if native_slots {
        println!("cargo::rustc-cfg=aktor_native_slots");
    }
    if native_slots || browser_threads {
        println!("cargo::rustc-cfg=aktor_atomic_slots");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_main_turn)");
    if dedicated || feature("BEVY") || (wasm && os == "unknown" && feature("WASM_BROWSER_WORKERS"))
    {
        println!("cargo::rustc-cfg=aktor_main_turn");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_dedicated)");
    if dedicated {
        println!("cargo::rustc-cfg=aktor_dedicated");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_browser)");
    if browser {
        println!("cargo::rustc-cfg=aktor_browser");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_browser_local)");
    if wasm && os == "unknown" && feature("BROWSER_LOCAL") {
        println!("cargo::rustc-cfg=aktor_browser_local");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_stopping)");
    if dedicated || feature("BEVY") || (feature("LOCAL") && feature("STD")) {
        println!("cargo::rustc-cfg=aktor_stopping");
    }

    if os == "none" || (wasm && !browser) {
        println!("cargo::rustc-cfg=aktor_host_producer");
    }
    println!("cargo::rustc-check-cfg=cfg(aktor_serve_selected)");

    if wasm && os != "unknown" {
        println!(
            "cargo::error=aktor does not support non-browser Wasm targets. Use wasm32-unknown-unknown for browser builds."
        );
    }

    if wasm && os == "unknown" && !browser {
        if feature("TOKIO") {
            println!(
                "cargo::error=aktor's `tokio` feature has nothing to run on wasm32-unknown-unknown. Add `browser_local`, or `wasm_browser_workers` for the worker build."
            );
        }

        if feature("STD_THREAD") {
            println!(
                "cargo::error=aktor's `std_thread` feature has nothing to run on wasm32-unknown-unknown, StdThread is native only. Leave it out of the page build."
            );
        }
    }

    // Rust can test a specific cfg value, but only Cargo tells us whether any value was set.
    if env::var_os("CARGO_CFG_AKTOR_SERVE").is_some()
        && env::var_os("CARGO_FEATURE_WASM_BROWSER_WORKER_SERVER").is_some()
    {
        println!("cargo::rustc-cfg=aktor_serve_selected");
    }
    Ok(())
}

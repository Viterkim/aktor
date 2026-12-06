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

    // Cross core calls still answer with a delivery error, they look failures up by id.
    println!("cargo::rustc-check-cfg=cfg(aktor_cross_core)");
    let atomics = env::var("CARGO_CFG_TARGET_FEATURE")
        .is_ok_and(|features| features.split(',').any(|feature| feature == "atomics"));
    if feature("EMBASSY_CROSS_CORE") || (wasm && atomics && feature("WASM_THREADS")) {
        println!("cargo::rustc-cfg=aktor_cross_core");
    }

    // Main actors whose calls run inside a turn, the turn sees a call stuck on a dead actor.
    println!("cargo::rustc-check-cfg=cfg(aktor_main_turn)");
    if dedicated || feature("BEVY") || (wasm && os == "unknown" && feature("WASM_BROWSER_WORKERS"))
    {
        println!("cargo::rustc-cfg=aktor_main_turn");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_dedicated)");
    if dedicated {
        println!("cargo::rustc-cfg=aktor_dedicated");
    }

    // The browser with BrowserLocal or browser workers, page and worker builds alike.
    println!("cargo::rustc-check-cfg=cfg(aktor_browser)");
    if browser {
        println!("cargo::rustc-cfg=aktor_browser");
    }

    // BrowserLocal on the page, so the code doesn't repeat the target next to the feature.
    println!("cargo::rustc-check-cfg=cfg(aktor_browser_local)");
    if wasm && os == "unknown" && feature("BROWSER_LOCAL") {
        println!("cargo::rustc-cfg=aktor_browser_local");
    }

    // aktor_stopping() answers inside native owners and inside local owners with std.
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

    // TokioTask and StdThread are native only, so on the page without a browser feature these
    // would build but give nothing to run.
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

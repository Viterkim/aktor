use std::env;

fn main() -> Result<(), env::VarError> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(aktor_host_producer)");
    let os = env::var("CARGO_CFG_TARGET_OS")?;
    let wasm = env::var("CARGO_CFG_TARGET_FAMILY")
        .is_ok_and(|families| families.split(',').any(|family| family == "wasm"));
    let feature = |name| env::var_os(format!("CARGO_FEATURE_{name}")).is_some();

    println!("cargo::rustc-check-cfg=cfg(aktor_shared_group)");
    if (!wasm && (feature("TOKIO") || feature("STD_THREAD")))
        || (wasm
            && os == "unknown"
            && (feature("WASM_BROWSER_WORKERS") || feature("BROWSER_LOCAL")))
    {
        println!("cargo::rustc-cfg=aktor_shared_group");
    }

    // Cross core calls still answer with a delivery error, they look failures up by id.
    println!("cargo::rustc-check-cfg=cfg(aktor_cross_core)");
    let atomics = env::var("CARGO_CFG_TARGET_FEATURE")
        .is_ok_and(|features| features.split(',').any(|feature| feature == "atomics"));
    if feature("EMBASSY_CROSS_CORE") || (wasm && atomics && feature("WASM_THREADS")) {
        println!("cargo::rustc-cfg=aktor_cross_core");
    }

    println!("cargo::rustc-check-cfg=cfg(aktor_dedicated)");
    if !wasm && (feature("TOKIO") || feature("STD_THREAD")) {
        println!("cargo::rustc-cfg=aktor_dedicated");
    }

    let standalone = wasm
        && ["BROWSER_LOCAL", "WASM_BROWSER_WORKERS", "TOKIO"]
            .iter()
            .all(|name| !feature(name));
    if os == "none" || standalone {
        println!("cargo::rustc-cfg=aktor_host_producer");
    }
    println!("cargo::rustc-check-cfg=cfg(aktor_serve_selected)");

    if wasm && os != "unknown" {
        panic!(
            "aktor does not support non-browser Wasm targets. Use wasm32-unknown-unknown for browser builds."
        );
    }

    // Rust can test a specific cfg value, but only Cargo tells us whether any value was set.
    if env::var_os("CARGO_CFG_AKTOR_SERVE").is_some()
        && env::var_os("CARGO_FEATURE_WASM_BROWSER_WORKER_SERVER").is_some()
    {
        println!("cargo::rustc-cfg=aktor_serve_selected");
    }
    Ok(())
}

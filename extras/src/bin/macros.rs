use er::*;
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
};

#[derive(Er)]
enum ExpandErr {
    #[er(default)]
    Run,
    Failed {
        code: Option<i32>,
    },
}
fn expand(folder: &Path, source: &str) -> ErResult<usize, ExpandErr> {
    fs::write(folder.join("src/lib.rs"), source).er(())?;

    let output = Command::new(env!("CARGO"))
        .current_dir(folder)
        .args([
            "rustc",
            "--offline",
            "--quiet",
            "--lib",
            "--target-dir",
            "..",
            "--",
            "-Zunpretty=expanded",
        ])
        .env("RUSTC_BOOTSTRAP", "1")
        .stderr(Stdio::inherit())
        .output()
        .er(())?;

    if !output.status.success() {
        er_bail!(ExpandErr::failed(output.status.code()));
    }

    Ok(output
        .stdout
        .iter()
        .filter(|b| !b.is_ascii_whitespace())
        .count())
}

fn main() -> ErMain {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let target = root.join("target");
    fs::create_dir_all(&target).er(())?;
    let probe = tempfile::tempdir_in(target).er(())?;
    let folder = probe.path();

    fs::create_dir(folder.join("src")).er(())?;
    fs::copy(root.join("Cargo.lock"), folder.join("Cargo.lock")).er(())?;
    fs::write(
        folder.join("Cargo.toml"),
        r#"
[package]
name = "expansion"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
aktor = { path = "../../../aktor", features = ["tokio"] }

[workspace]
"#,
    )
    .er(())?;

    let function = "async fn set_volume(volume: &mut u64, value: u64) { *volume = value; }";
    let derive = "#[derive(aktor::AktorData)]";
    let variants = (0..100)
        .map(|i| format!("Event{i}(u64),"))
        .collect::<String>();
    let big = format!("enum Event {{ {variants} }}");

    for (name, attr, source) in [
        ("#[aktor] function", "#[aktor::aktor]", function),
        (
            "#[aktor(latest)] function",
            "#[aktor::aktor(latest)]",
            function,
        ),
        (
            "AktorData struct, 2 fields",
            derive,
            "struct User { id: u64, name: String }",
        ),
        (
            "AktorData enum, 3 variants",
            derive,
            "enum Status { Pending, Ready(u64), Failed(String) }",
        ),
        ("AktorData enum, 100 variants", derive, big.as_str()),
    ] {
        let plain = expand(folder, source).er(())?;
        let full = expand(folder, &format!("{attr} {source}")).er(())?;
        println!("{name:32} {:7} bytes", full - plain);
    }

    Ok(())
}

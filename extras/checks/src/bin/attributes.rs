use aktor_checks::{Result, process};
use deser_value::Value;
use er::*;
use std::{
    collections::BTreeSet,
    env, fs, io,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

fn rustc_output(command: Command) -> Result<Vec<u8>> {
    let output = process::output(command, Duration::from_secs(30))?;

    if !output.status.success() {
        return Err(format!(
            "compiler failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }

    Ok(output.stdout)
}

fn artifact_name(name: &str, kind: &str, source: &Path) -> Result<String> {
    let mut command = Command::new("rustc");
    command.args([
        "--crate-name",
        name,
        "--crate-type",
        kind,
        "--print",
        "file-names",
    ]);
    command.arg(source);

    Ok(String::from_utf8(rustc_output(command)?)?.trim().to_owned())
}

fn check() -> Result<()> {
    let artifacts = env::args_os()
        .nth(1)
        .ok_or("usage: attributes CARGO_ARTIFACTS")?;
    let messages = fs::read_to_string(artifacts)?;

    let mut aktor = None;
    let mut er = None;
    let mut dependencies = BTreeSet::new();

    for line in messages.lines() {
        let message: Value = deser_json::from_str(line)?;

        if message["reason"] != "compiler-artifact" {
            continue;
        }

        let filenames = message["filenames"]
            .as_seq()
            .ok_or("artifact has no filenames")?;

        for filename in filenames {
            let filename = filename
                .as_str()
                .ok_or("artifact filename is not a string")?;
            let path = Path::new(filename);

            if let Some(parent) = path.parent() {
                dependencies.insert(parent.to_path_buf());
            }

            if path.extension().is_none_or(|extension| extension != "rlib") {
                continue;
            }

            if message["target"]["name"] == "er" {
                er = Some(path.to_path_buf());
            } else if message["target"]["name"] == "aktor" {
                aktor = Some(path.to_path_buf());
            }
        }
    }

    let aktor = aktor.ok_or("Cargo produced no Aktor library artifact")?;
    let er = er.ok_or("Cargo produced no er library artifact")?;

    let directory = tempfile::tempdir()?;
    let probe_source = Path::new("aktor/tests/attributes/probe.rs");
    let calls_source = Path::new("aktor/tests/attributes/calls.rs");
    let probe = directory
        .path()
        .join(artifact_name("probe", "proc-macro", probe_source)?);
    let composition = directory
        .path()
        .join(artifact_name("composition", "bin", calls_source)?);

    let mut command = Command::new("rustc");
    command.args([
        "--edition=2024",
        "--crate-type=proc-macro",
        "--crate-name=probe",
    ]);
    command.arg(probe_source).arg("-o").arg(&probe);
    rustc_output(command)?;

    let manifest = fs::canonicalize("aktor")?;
    let add_dependencies = |command: &mut Command| {
        command.env("CARGO_MANIFEST_DIR", &manifest);
        for directory in &dependencies {
            command
                .arg("-L")
                .arg(format!("dependency={}", directory.display()));
        }
    };

    let mut command = Command::new("rustc");
    command.args(["--edition=2024", "--test", "--extern"]);
    command.arg(format!("aktor={}", aktor.display()));
    command.arg("--extern").arg(format!("er={}", er.display()));
    command
        .arg("--extern")
        .arg(format!("probe={}", probe.display()));
    add_dependencies(&mut command);
    command.arg(calls_source).arg("-o").arg(&composition);

    let compiled = process::output(command, Duration::from_secs(30))?;
    let diagnostics = String::from_utf8(compiled.stderr)?;
    let deprecations: Vec<_> = diagnostics
        .lines()
        .filter(|line| line.starts_with("warning: use of deprecated"))
        .collect();
    if !compiled.status.success()
        || diagnostics.contains("unfulfilled")
        || deprecations
            != [
                "warning: use of deprecated function `old`: use fresh",
                "warning: use of deprecated function `old_generic`: use fresh",
                "warning: use of deprecated type alias `old_generic`: use fresh",
            ]
    {
        return Err(format!("attribute diagnostics differed:\n{diagnostics}").into());
    }

    let output = process::output(Command::new(&composition), Duration::from_secs(30))?;
    print!("{}", String::from_utf8_lossy(&output.stdout));

    if !output.status.success() {
        return Err(format!(
            "attribute composition failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }

    let mut fixtures: Vec<PathBuf> = fs::read_dir("aktor/tests/ui")?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<_>>()?;
    fixtures.sort();

    for fixture in fixtures {
        if fixture
            .extension()
            .is_none_or(|extension| extension != "rs")
        {
            continue;
        }

        let mut command = Command::new("rustc");
        command.args(["--edition=2024", "--crate-type=lib", "--extern"]);
        command.arg(format!("aktor={}", aktor.display()));
        add_dependencies(&mut command);
        command.arg("--out-dir").arg(directory.path()).arg(&fixture);

        let output = process::output(command, Duration::from_secs(30))?;
        let expected = fs::read_to_string(fixture.with_extension("stderr"))?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        let matches = expected.lines().all(|line| {
            let line = line.trim();
            match line.strip_prefix('!') {
                Some(forbidden) => !stderr.contains(forbidden),
                None => stderr.contains(line),
            }
        });

        if output.status.success() || !matches {
            return Err(format!(
                "{}: expected {}\n{stderr}",
                fixture.display(),
                expected.trim()
            )
            .into());
        }

        println!("{}: rejected as expected", fixture.display());
    }

    Ok(())
}

fn main() -> ErMain {
    check().er(())?;
    Ok(())
}

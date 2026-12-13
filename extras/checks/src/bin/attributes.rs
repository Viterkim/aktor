use aktor_checks::{Result, process};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

fn compiler(toolchain: &str) -> Command {
    if toolchain.is_empty() {
        Command::new("rustc")
    } else {
        let mut command = Command::new("rustup");
        command.args(["run", toolchain, "rustc"]);
        command
    }
}

fn checked(command: Command) -> Result<Vec<u8>> {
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

fn filename(toolchain: &str, name: &str, kind: &str, source: &Path) -> Result<String> {
    let mut command = compiler(toolchain);
    command.args([
        "--crate-name",
        name,
        "--crate-type",
        kind,
        "--print",
        "file-names",
    ]);
    command.arg(source);

    Ok(String::from_utf8(checked(command)?)?.trim().to_owned())
}

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let messages = args
        .next()
        .ok_or("usage: attributes CARGO_ARTIFACTS [TOOLCHAIN]")?;
    let toolchain = args.next().unwrap_or_default();
    let messages: Vec<Value> = fs::read_to_string(messages)?
        .lines()
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()?;
    let mut library = None;
    let mut er = None;
    let mut dependencies = BTreeSet::new();

    for message in messages {
        if message["reason"] != "compiler-artifact" {
            continue;
        }

        let filenames = message["filenames"]
            .as_array()
            .ok_or("artifact has no filenames")?;

        for filename in filenames {
            let filename = filename
                .as_str()
                .ok_or("artifact filename is not a string")?;
            let path = Path::new(filename);

            if let Some(parent) = path.parent() {
                dependencies.insert(parent.to_path_buf());
            }

            if message["target"]["name"] == "er"
                && path
                    .extension()
                    .is_some_and(|extension| extension == "rlib")
            {
                er = Some(path.to_path_buf());
            }

            if message["target"]["name"] == "aktor"
                && path
                    .extension()
                    .is_some_and(|extension| extension == "rlib")
            {
                library = Some(path.to_path_buf());
            }
        }
    }

    let library = library.ok_or("Cargo produced no Aktor library artifact")?;
    let er = er.ok_or("Cargo produced no er library artifact")?;
    let directory = tempfile::tempdir()?;
    let probe_source = Path::new("aktor/tests/attributes/probe.rs");
    let calls_source = Path::new("aktor/tests/attributes/calls.rs");
    let probe = directory
        .path()
        .join(filename(&toolchain, "probe", "proc-macro", probe_source)?);
    let composition =
        directory
            .path()
            .join(filename(&toolchain, "composition", "bin", calls_source)?);
    let mut command = compiler(&toolchain);
    command.args([
        "--edition=2024",
        "--crate-type=proc-macro",
        "--crate-name=probe",
    ]);
    command.arg(probe_source).arg("-o").arg(&probe);
    checked(command)?;

    let manifest = fs::canonicalize("aktor")?;
    let search = |command: &mut Command| {
        command.env("CARGO_MANIFEST_DIR", &manifest);
        for directory in &dependencies {
            command
                .arg("-L")
                .arg(format!("dependency={}", directory.display()));
        }
    };
    let mut command = compiler(&toolchain);
    command.args(["--edition=2024", "--test", "--extern"]);
    command.arg(format!("aktor={}", library.display()));
    command.arg("--extern").arg(format!("er={}", er.display()));
    command
        .arg("--extern")
        .arg(format!("probe={}", probe.display()));
    search(&mut command);
    command.arg(calls_source).arg("-o").arg(&composition);
    let compiled = process::output(command, Duration::from_secs(30))?;
    let diagnostics = String::from_utf8(compiled.stderr)?;
    let deprecations: Vec<_> = diagnostics
        .lines()
        .filter(|line| line.starts_with("warning: use of deprecated function"))
        .collect();
    if !compiled.status.success()
        || deprecations
            != [
                "warning: use of deprecated function `old`: use fresh",
                "warning: use of deprecated function `old_generic`: use fresh",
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
        .collect::<std::io::Result<_>>()?;
    fixtures.sort();

    for fixture in fixtures {
        if fixture
            .extension()
            .is_none_or(|extension| extension != "rs")
        {
            continue;
        }

        let mut command = compiler(&toolchain);
        command.args(["--edition=2024", "--crate-type=lib", "--extern"]);
        command.arg(format!("aktor={}", library.display()));
        search(&mut command);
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

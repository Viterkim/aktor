use crate::{Result, process::Process, server::Server};
use deser_value::{Value, value};
use std::{
    collections::HashSet,
    env, fs,
    io::{BufRead, BufReader},
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tungstenite::{Message, WebSocket, client};

pub struct Browser {
    socket: WebSocket<TcpStream>,
    next: u64,
    pub session: String,
    _process: Process,
    _profile: TempDir,
    loaded: HashSet<String>,
    deadline: Instant,
    pub errors: Vec<Value>,
}
impl Browser {
    pub fn start(binary: &Path) -> Result<Self> {
        let deadline = Instant::now() + Duration::from_secs(120);
        let profile = tempfile::tempdir()?;
        let mut command = Command::new(binary);
        command.args([
            "--headless=new",
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--disable-popup-blocking",
            "--autoplay-policy=no-user-gesture-required",
            "--remote-debugging-port=0",
        ]);
        command.arg(format!("--user-data-dir={}", profile.path().display()));
        command
            .arg("about:blank")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        let mut process = Process::spawn(command)?;
        let stderr = process
            .child
            .stderr()
            .take()
            .ok_or("browser has no stderr pipe")?;
        let (ready, started) = mpsc::channel();

        thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let line = match line {
                    Ok(line) => line,
                    Err(error) => {
                        eprintln!("Chromium stderr: {error}");
                        break;
                    }
                };

                if let Some(address) = line.strip_prefix("DevTools listening on ") {
                    // The harness may have timed out waiting for Chromium.
                    let _ = ready.send(address.to_owned());
                } else if line.contains("ERROR") {
                    eprintln!("Chromium: {line}");
                }
            }
        });

        let address = started.recv_timeout(Duration::from_secs(15))?;
        let endpoint = address
            .strip_prefix("ws://")
            .ok_or("invalid DevTools address")?;
        let host = endpoint
            .split('/')
            .next()
            .ok_or("DevTools address has no host")?;
        let stream = TcpStream::connect(host)?;
        stream.set_read_timeout(Some(deadline.saturating_duration_since(Instant::now())))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let (socket, _) = client(address, stream)?;

        let mut browser = Self {
            socket,
            next: 0,
            session: String::new(),
            _process: process,
            _profile: profile,
            loaded: HashSet::new(),
            deadline,
            errors: Vec::new(),
        };
        let context = browser.command("Target.createBrowserContext", value!({}))?;
        let target = browser.command(
            "Target.createTarget",
            value!({
                "url": "about:blank", "browserContextId": context["browserContextId"].clone(),
            }),
        )?;
        let attached = browser.command(
            "Target.attachToTarget",
            value!({
                "targetId": target["targetId"].clone(), "flatten": true,
            }),
        )?;

        browser.session = attached["sessionId"]
            .as_str()
            .ok_or("no page session")?
            .to_owned();
        browser.command("Runtime.enable", value!({}))?;
        browser.command("Page.enable", value!({}))?;
        browser.command("Page.setLifecycleEventsEnabled", value!({"enabled": true}))?;

        Ok(browser)
    }

    pub fn command(&mut self, method: &str, params: Value) -> Result<Value> {
        self.next += 1;
        let id = self.next;
        let mut request = value!({ "id": id, "method": method, "params": params });

        if !self.session.is_empty() {
            request["sessionId"] = Value::from(&self.session);
        }

        self.socket
            .send(Message::Text(deser_json::to_string(&request)?.into()))?;

        loop {
            let message = self.read()?;

            if let Message::Text(text) = message {
                let message: Value = deser_json::from_str(&text)?;
                self.record(&message)?;

                if message["id"] == id {
                    if let Some(error) = message.get("error") {
                        return Err(format!("{method}: {error:?}").into());
                    }

                    return Ok(message["result"].clone());
                }
            }
        }
    }

    fn read(&mut self) -> Result<Message> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            return Err("browser checks exceeded their 120 second deadline".into());
        }

        self.socket.get_ref().set_read_timeout(Some(remaining))?;
        Ok(self.socket.read()?)
    }

    fn record(&mut self, message: &Value) -> Result<()> {
        if message["method"] == "Runtime.consoleAPICalled"
            && let Some(arguments) = message["params"]["args"].as_seq()
        {
            let arguments: Vec<_> = arguments
                .iter()
                .map(|argument| {
                    let value = argument.get("value").unwrap_or(&argument["description"]);

                    value
                        .as_str()
                        .map_or_else(|| format!("{value:?}"), str::to_owned)
                })
                .collect();

            println!("{}", arguments.join(" "));
        }

        if message["method"] == "Runtime.exceptionThrown" {
            self.errors.push(message["params"].clone());
            return Err(format!(
                "uncaught browser exception:\n{}",
                exception_text(&message["params"]["exceptionDetails"])
            )
            .into());
        }

        if message["method"] == "Page.lifecycleEvent"
            && message["params"]["name"] == "load"
            && let Some(loader) = message["params"]["loaderId"].as_str()
        {
            self.loaded.insert(loader.to_owned());
        }

        Ok(())
    }

    pub fn navigate(&mut self, url: &str) -> Result<()> {
        let result = self.command("Page.navigate", value!({"url": url}))?;

        if let Some(error) = result.get("errorText") {
            return Err(format!("page navigation failed: {error:?}").into());
        }

        let loader = result["loaderId"]
            .as_str()
            .ok_or("navigation has no document loader")?;

        while !self.loaded.contains(loader) {
            if let Message::Text(message) = self.read()? {
                self.record(&deser_json::from_str(&message)?)?;
            }
        }

        self.wait_ready()
    }

    pub fn evaluate(&mut self, expression: &str) -> Result<Value> {
        let result = self.command(
            "Runtime.evaluate",
            value!({
                "expression": expression, "awaitPromise": true, "returnByValue": true,
            }),
        )?;

        if let Some(error) = result.get("exceptionDetails") {
            return Err(format!("browser evaluation failed:\n{}", exception_text(error)).into());
        }

        Ok(result["result"]["value"].clone())
    }

    pub fn wait_ready(&mut self) -> Result<()> {
        self.evaluate("waitForPageReady()")?;
        Ok(())
    }
}

fn exception_text(details: &Value) -> String {
    details["exception"]["description"]
        .as_str()
        .or_else(|| details["exception"]["value"].as_str())
        .or_else(|| details["text"].as_str())
        .map_or_else(|| format!("{details:?}"), str::to_owned)
}

pub fn executable() -> Result<PathBuf> {
    if let Some(path) = env::var_os("AKTOR_CHROMIUM") {
        return Ok(PathBuf::from(path));
    }

    let paths = env::var_os("PATH").unwrap_or_default();

    for directory in env::split_paths(&paths) {
        for name in [
            "chromium",
            "chromium-browser",
            "google-chrome",
            "chrome.exe",
            "msedge.exe",
        ] {
            let path = directory.join(name);

            if path.is_file() {
                return Ok(path);
            }
        }
    }

    let cache = env::var_os("XDG_CACHE_HOME")
        .or_else(|| env::var_os("LOCALAPPDATA"))
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("HOME").map(|home| {
                PathBuf::from(home).join(if cfg!(target_os = "macos") {
                    "Library/Caches"
                } else {
                    ".cache"
                })
            })
        });
    let browsers = env::var_os("PLAYWRIGHT_BROWSERS_PATH")
        .map(PathBuf::from)
        .or_else(|| cache.map(|cache| cache.join("ms-playwright")));

    if let Some(cache) = browsers
        && let Some(path) = cached_executable(&cache)?
    {
        return Ok(path);
    }

    Err("set AKTOR_CHROMIUM to a Chromium, Chrome or Edge executable".into())
}

fn cached_executable(cache: &Path) -> std::io::Result<Option<PathBuf>> {
    let entries = match fs::read_dir(cache) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut installations = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("chromium-") {
            installations.push(entry.path());
        }
    }
    installations.sort();

    for installation in installations.into_iter().rev() {
        for binary in [
            "chrome-linux64/chrome",
            "chrome-linux/chrome",
            "chrome-win64/chrome.exe",
            "chrome-win/chrome.exe",
            "chrome-mac/Chromium.app/Contents/MacOS/Chromium",
        ] {
            let path = installation.join(binary);

            if path.is_file() {
                return Ok(Some(path));
            }
        }
    }

    Ok(None)
}

pub fn check(root: &Path) -> Result<()> {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("browser")
        .canonicalize()?;
    let server = Server::start(&root.join("integrations/worker/web"), &fixtures)?;
    let mut browser = Browser::start(&executable()?)?;
    let preload = fs::read_to_string(fixtures.join("init.js"))?;

    browser.command(
        "Page.addScriptToEvaluateOnNewDocument",
        value!({"source": preload}),
    )?;
    browser.navigate(&server.url())?;

    let token = deser_json::to_string(&server.token)?;
    browser.evaluate(&format!(
        "import('/__aktor_checks.js').then(checks => checks.beforeReload({token}))"
    ))?;

    browser.navigate(&server.url())?;
    browser.evaluate("import('/__aktor_checks.js').then(checks => checks.afterReload())")?;

    if !browser.errors.is_empty() {
        return Err(format!("frontend errors: {:?}", browser.errors).into());
    }

    println!(
        "Chromium: worker lifecycle, admission, latest, SQLite and DataChannel checks passed."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use er::*;

    #[test]
    fn cached_browser() -> ErTest {
        let cache = tempfile::tempdir()?;
        assert!(cached_executable(cache.path())?.is_none());

        let browser = cache.path().join("chromium-1243/chrome-linux64/chrome");
        fs::create_dir_all(browser.parent().er_test()?)?;
        fs::write(&browser, [])?;
        fs::create_dir(cache.path().join("chromium-9999"))?;

        assert_eq!(cached_executable(cache.path())?, Some(browser.clone()));

        fs::remove_file(browser)?;
        assert!(cached_executable(cache.path())?.is_none());

        Ok(())
    }
}

use er::ErPanicTextExt;
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

static NEXT: AtomicU64 = AtomicU64::new(1);

pub struct Server {
    pub address: SocketAddr,
    pub token: String,
    stopped: Arc<AtomicBool>,
    serving: Option<JoinHandle<Vec<String>>>,
}
impl Server {
    pub fn start(root: &Path, checks: &Path) -> io::Result<Self> {
        Self::start_with(root, checks, false)
    }

    pub fn isolated(root: &Path, checks: &Path) -> io::Result<Self> {
        Self::start_with(root, checks, true)
    }

    fn start_with(root: &Path, checks: &Path, isolated: bool) -> io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let address = listener.local_addr()?;
        let token = format!(
            "aktor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        let identity = token.clone();
        let root = root.canonicalize()?;
        let checks = checks.canonicalize()?;

        let serving = thread::spawn(move || {
            let mut requests = Vec::new();
            let mut errors = Vec::new();

            for stream in listener.incoming() {
                if stop.load(Ordering::Acquire) {
                    break;
                }

                let stream = match stream {
                    Ok(stream) => stream,
                    Err(error) => {
                        errors.push(format!("HTTP accept: {error}"));
                        break;
                    }
                };
                let root = root.clone();
                let checks = checks.clone();
                let identity = identity.clone();

                requests.push(thread::spawn(move || {
                    serve(stream, &root, &checks, &identity, isolated)
                }));
            }

            for request in requests {
                match request.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => errors.push(format!("HTTP: {error}")),
                    Err(panic) => errors.push(format!("HTTP request {}", panic.er_panic_text())),
                }
            }
            errors
        });

        Ok(Self {
            address,
            token,
            stopped,
            serving: Some(serving),
        })
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        let mut errors = Vec::new();
        if let Err(error) = TcpStream::connect(self.address) {
            errors.push(format!("HTTP shutdown: {error}"));
        }

        if let Some(serving) = self.serving.take()
            && (errors.is_empty() || serving.is_finished())
        {
            match serving.join() {
                Ok(requests) => errors.extend(requests),
                Err(panic) => errors.push(format!("HTTP server {}", panic.er_panic_text())),
            }
        }

        if !errors.is_empty() {
            crate::cleanup_failed(errors.join("\n"));
        }
    }
}

fn asset(root: &Path, path: &str) -> io::Result<Option<PathBuf>> {
    let path = match path.strip_prefix('/') {
        Some("") => "index.html",
        Some(path) => path,
        None => return Ok(None),
    };
    let file = match root.join(path).canonicalize() {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };

    Ok(file.starts_with(root).then_some(file))
}

fn serve(
    mut stream: TcpStream,
    root: &Path,
    checks: &Path,
    token: &str,
    isolated: bool,
) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;

    let mut request = String::new();
    let mut reader = BufReader::new((&stream).take(8192));
    match reader.read_line(&mut request) {
        Ok(0) => return Ok(()),
        // Chromium opens connections ahead and never asks for anything on some of them.
        Err(error)
            if request.is_empty()
                && matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
        {
            return Ok(());
        }
        Ok(_) => {}
        Err(error) => return Err(error),
    }

    // A real request, on a busy computer the rest can take its time.
    stream.set_read_timeout(Some(Duration::from_secs(60)))?;
    stream.set_write_timeout(Some(Duration::from_secs(60)))?;

    loop {
        let mut header = String::new();
        let read = reader.read_line(&mut header)?;

        if read == 0 || header == "\r\n" || header == "\n" {
            break;
        }
    }

    let mut words = request.split_whitespace();
    let method = words.next();
    let path = words.next().unwrap_or("").split('?').next().unwrap_or("");

    let (status, content, kind) = if method != Some("GET") {
        ("405 Method Not Allowed", Vec::new(), "text/plain")
    } else if path == "/__aktor_check" {
        ("200 OK", token.as_bytes().to_vec(), "text/plain")
    } else {
        let file = if path == "/__aktor_checks.js" {
            Some(checks.join("check.js"))
        } else {
            asset(root, path)?
        };

        match file {
            Some(file) => {
                let content = fs::read(&file)?;
                let kind = match file.extension().and_then(|extension| extension.to_str()) {
                    Some("js") => "text/javascript",
                    Some("wasm") => "application/wasm",
                    Some("html") => "text/html; charset=utf-8",
                    _ => "application/octet-stream",
                };

                ("200 OK", content, kind)
            }
            None => ("404 Not Found", b"not found".to_vec(), "text/plain"),
        }
    };

    let isolation = if isolated {
        "Cross-Origin-Opener-Policy: same-origin\r\nCross-Origin-Embedder-Policy: require-corp\r\n"
    } else {
        ""
    };

    let response = write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: {kind}\r\nCache-Control: no-store\r\n{isolation}Connection: close\r\n\r\n",
        content.len()
    )
    .and_then(|()| stream.write_all(&content))
    .and_then(|()| stream.flush());

    match response {
        // Chromium can leave the page before it reads the response.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
            ) =>
        {
            Ok(())
        }
        result => result,
    }
}

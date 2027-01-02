#[cfg(target_family = "wasm")]
pub use browser::*;
#[cfg(not(target_family = "wasm"))]
pub use desktop::*;

#[cfg(not(target_family = "wasm"))]
mod desktop {
    use aktor::*;
    use std::time::Duration;

    pub const THREAD: AktorThreadKind = AktorThreadKind::Std;
    pub const PROCESS: AktorProcess = AktorProcess::Exit;
    pub const ACTOR: AktorKind::StdThread = AktorKind::StdThread;

    pub fn run(app: impl Future<Output = ()> + 'static) {
        aktor_block_on(app);
    }

    pub async fn next_frame() {
        std::thread::sleep(Duration::from_millis(16));
    }

    pub fn show_error(report: &str) {
        eprintln!("{report}");
    }
}

#[cfg(target_family = "wasm")]
mod browser {
    use aktor::*;
    use std::time::Duration;

    pub const THREAD: AktorThreadKind = AktorThreadKind::Browser;
    pub const PROCESS: AktorProcess = AktorProcess::KeepRunning;
    pub const ACTOR: AktorKind::BrowserThread = AktorKind::BrowserThread;

    pub fn run(app: impl Future<Output = ()> + 'static) {
        wasm_bindgen_futures::spawn_local(app);
    }

    pub async fn next_frame() {
        let _ = aktor_browser_sleep(Duration::from_millis(16)).await;
    }

    pub fn show_error(report: &str) {
        web_sys::console::error_1(&report.into());
    }
}

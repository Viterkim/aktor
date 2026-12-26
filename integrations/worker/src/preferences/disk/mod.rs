#[cfg(target_family = "wasm")]
mod browser;
#[cfg(not(target_family = "wasm"))]
mod desktop;

#[cfg(target_family = "wasm")]
pub use browser::Disk;
#[cfg(not(target_family = "wasm"))]
pub use desktop::Disk;

mod lifecycle;

#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    feature = "std",
    not(target_family = "wasm")
))]
pub fn spawn_thread(name: &str, work: Box<dyn FnOnce() + Send>) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(work)
        .map(drop)
}

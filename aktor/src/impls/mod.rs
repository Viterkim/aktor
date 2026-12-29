#[cfg(any(aktor_shared_group, feature = "local"))]
mod lifecycle;
#[cfg(feature = "transport")]
mod worker_start;

#[cfg(aktor_dedicated)]
pub fn spawn_thread(name: &str, work: Box<dyn FnOnce() + Send>) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(work)
        .map(drop)
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn validate_capacity(capacity: usize, max: usize) -> Result<(), crate::AktorSetupError> {
    if !(1..=max).contains(&capacity) {
        return Err(crate::AktorSetupError::InvalidCapacity(capacity));
    }

    Ok(())
}

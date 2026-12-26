use crate::preferences::OpenError;
use er::*;
use std::convert::Infallible;

pub struct Disk;
impl Disk {
    pub async fn open() -> ErResult<Self, OpenError> {
        Ok(Self)
    }

    pub fn pause(self) -> Result<(), Infallible> {
        Ok(())
    }
}

mod impls;

use crate::{lock::Mutex, waker::StoredWaker};
use core::task::{Poll, Waker};

#[derive(Debug)]
pub struct Completion<O, E>(pub Mutex<Progress<O, E>>);

#[derive(Debug)]
pub enum Progress<O, E> {
    Waiting(StoredWaker),
    Ready(Result<O, E>),
    Abandoned,
    Consumed,
}

pub trait Answer<O, E>: Send + Sync {
    fn completion(&self) -> &Completion<O, E>;
}

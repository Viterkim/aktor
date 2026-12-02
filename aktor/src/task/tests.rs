use super::{AktorTaskState, Call};
use core::{future::Ready, mem::size_of};

#[test]
fn call_storage() {
    type Input = [u8; 1024];
    type Body = Ready<(AktorTaskState<()>, Input)>;

    assert!(size_of::<Call<(), Input, Input, Body>>() < size_of::<Input>() + size_of::<Body>());
}

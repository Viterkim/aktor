use aktor::{Aktor, aktor};
use std::borrow::Cow;

#[aktor(crate = aktor)]
async fn write(state: &mut String, input: &str) {
    state.push_str(input);
}

#[aktor(crate = aktor)]
async fn write_cow(state: &mut String, input: Cow<str>) {
    state.push_str(&input);
}

#[aktor(crate = aktor)]
struct Database {
    rows: usize,
}

pub async fn calls(state: &mut String, handle: &Aktor<String>, database: &Database) -> usize {
    write(state, "a").await;
    drop(write(handle, "b").push());
    let _ = write::latest(handle);
    database.rows
}

#[aktor(crate = aktor)]
async fn attribute(_: &String, #[allow(unused_variables)] input: u32) {}

#[aktor(crate = aktor)]
async fn read(_: &String) -> Option<impl Iterator<Item = u8>> {
    Some(0..2)
}

#[aktor(crate = aktor)]
async fn borrowed(state: &String) -> &str {
    state
}

#[aktor(crate = aktor, worker)]
async fn generic<T>(_: &String, input: T) {}

#[aktor(crate = aktor)]
async fn owned_state(state: String) -> usize {
    state.len()
}

#[aktor(crate = aktor)]
async fn fixed_state<'a>(_: &'a usize)
where
    'a: 'static,
{
}

#[aktor(crate = aktor)]
async fn str(_: &usize) {}

use aktor::*;

struct Database;
struct Audio;

#[aktor(crate = aktor, role = Database)]
async fn read(state: &usize) -> usize {
    *state
}

#[aktor(crate = aktor)]
async fn forgotten(state: &usize) -> usize {
    *state
}

pub async fn another(audio: &Aktor<usize, Audio>) {
    read(audio).await;
}

pub async fn none_on_the_function(audio: &Aktor<usize, Audio>) {
    forgotten(audio).await;
}

pub async fn none_on_the_actor(plain: &Aktor<usize>) {
    read(plain).await;
}

pub async fn another_state(other: &Aktor<String, Audio>) {
    read(other).await;
}

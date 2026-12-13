use aktor::*;

struct Database;
struct Audio;

#[aktor(crate = aktor, role = Database)]
async fn read(state: &usize) -> usize {
    *state
}

fn queued(audio: &Aktor<usize, Audio>) {
    let _request = read(audio);
}

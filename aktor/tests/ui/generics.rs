use aktor::*;

#[aktor(crate = aktor)]
async fn generic<T: Send, const N: usize>(_: &u32, item: T) -> Option<T> {
    (N != 0).then_some(item)
}

pub async fn written_out(counter: &Aktor<u32>) {
    generic::<u8, 2>(counter, 1).await;
}

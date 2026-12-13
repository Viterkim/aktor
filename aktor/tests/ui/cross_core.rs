use aktor::*;
use std::rc::Rc;

#[aktor(crate = aktor)]
async fn input(counter: &mut u32, value: Rc<u32>) {
    *counter += *value;
}

#[aktor(crate = aktor)]
async fn output(counter: &u32) -> Rc<u32> {
    Rc::new(*counter)
}

pub async fn transferred_input(counter: &AktorCrossCore<u32>) {
    input(counter, Rc::new(1)).await;
}

pub async fn transferred_output(counter: &AktorCrossCore<u32>) {
    output(counter).await;
}

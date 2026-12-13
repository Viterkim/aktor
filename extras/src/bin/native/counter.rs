use super::CallErr;
use actify::actify;
use aktor::*;
use er::*;
use kameo::{
    Actor,
    message::{Context, Message},
};
use tokio::sync::{mpsc, oneshot};

#[derive(Actor, Clone, Debug)]
pub struct Counter(pub u64);
#[actify]
impl Counter {
    pub fn add(&mut self, amount: u64) -> u64 {
        self.0 += amount;
        self.0
    }
}

#[aktor]
pub async fn step(counter: &mut Counter, amount: u64) -> u64 {
    counter.add(amount)
}

#[aktor]
pub async fn increment(counter: &mut Counter) {
    counter.0 += 1;
}

pub struct Add(pub u64);
impl Message<Add> for Counter {
    type Reply = u64;

    async fn handle(&mut self, msg: Add, _: &mut Context<Self, Self::Reply>) -> u64 {
        self.add(msg.0)
    }
}

pub struct Call {
    amount: u64,
    reply: oneshot::Sender<u64>,
}

pub async fn serve(mut queue: mpsc::Receiver<Call>) {
    let mut counter = Counter(0);

    while let Some(call) = queue.recv().await {
        if call.reply.send(counter.add(call.amount)).is_err() {
            break;
        }
    }
}

pub async fn ask(sender: &mpsc::Sender<Call>) -> ErResult<u64, CallErr> {
    let (reply, answer) = oneshot::channel();
    sender.send(Call { amount: 1, reply }).await.er(())?;

    answer.await.er(())
}

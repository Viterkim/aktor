#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

pub mod support;

use aktor::*;
use er::*;
use support::{start, thread_definition};

#[test]
fn group_work_from_sync_code() -> ErTest {
    let (actor, app) = aktor_block_on(start(thread_definition((), 1))).er_test()?;

    let job = actor.spawn(async {}, AktorAtStop::MustFinish);
    aktor_block_on(job).er_test()?;

    aktor_block_on(app.close_now()).er_test()?;

    Ok(())
}

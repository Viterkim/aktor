#[path = "../../../cli.rs"]
mod cli;

use aktor_remote::{AktorAddress, AktorClient, AktorClientOptions};
use power_api::{PowerManager, PowerRemote, get_state, power_cycle_gnss};
use std::{process::ExitCode, time::Duration};

#[tokio::main]
async fn main() -> ExitCode {
    cli::exit(run().await)
}

async fn run() -> Result<(), cli::Report> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/aktor-power.sock".into());

    let power = AktorClient::<PowerManager, PowerRemote>::new(
        AktorAddress::Unix(path.into()),
        AktorClientOptions {
            timeout: Duration::from_secs(5),
            retry_delay: Duration::from_millis(100),
            max_idle: 1,
            compress: false,
            max_frame: aktor_remote::MAX_FRAME,
        },
    )?;

    let before = get_state(&power).await?;
    let cycled = power_cycle_gnss(&power, 1).await?;
    let after = get_state(&power).await?;

    println!("before: {before:?}, command: {cycled:?}, after: {after:?}");
    Ok(())
}

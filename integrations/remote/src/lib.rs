use aktor::{Pak, aktor};

pub struct PowerRemote;

#[aktor(remote)]
pub struct PowerManager {
    cycles: u32,
    target: i32,
    last_cycle: Option<jiff::Timestamp>,
}
#[aktor(remote)]
impl PowerManager {
    pub fn open() -> Self {
        Self {
            cycles: 0,
            target: 0,
            last_cycle: None,
        }
    }

    pub fn close(self) {
        println!("power manager closed after {} cycles", self.cycles);

        if let Some(at) = self.last_cycle {
            println!("the last one was at {at}");
        }
    }
}

#[derive(Pak, Debug)]
pub struct PowerState {
    pub cycles: u32,
    pub target: i32,
}

#[derive(Pak, Debug)]
pub enum PowerError {
    InvalidDuration,
}

#[aktor(remote, role = PowerRemote)]
pub async fn get_state(power: &PowerManager) -> PowerState {
    PowerState {
        cycles: power.cycles,
        target: power.target,
    }
}

#[aktor(remote, role = PowerRemote)]
pub async fn set_target(power: &mut PowerManager, target: i32) -> i32 {
    power.target = target;
    target
}

#[aktor(remote, role = PowerRemote)]
pub async fn power_cycle_gnss(power: &mut PowerManager, seconds: u32) -> Result<u32, PowerError> {
    if seconds == 0 {
        return Err(PowerError::InvalidDuration);
    }

    println!("cutting the GNSS power for {seconds} s");
    power.cycles += 1;
    power.last_cycle = Some(jiff::Timestamp::now());

    Ok(power.cycles)
}

use aktor::*;
use core::time::Duration;

fn missing_on_close() {
    let _startup = aktor_main(AktorMainSetup {
        start: async |_| {},
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    });
}

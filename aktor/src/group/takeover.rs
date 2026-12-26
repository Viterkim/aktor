use super::*;
use crate::{
    js::JsData,
    start_context::{GroupCreation, StartScope},
};
use er::*;
use std::sync::Weak;

/// The page closes the group with this when the browser thread that was closing it traps.
pub struct Driven {
    kill: WeakKill,
    actors: Weak<Mutex<Vec<Arc<Entry>>>>,
}

#[derive(Er)]
pub(crate) struct OpeningThreadCrashed {
    pub error: JsData,
}

impl AktorGroup {
    pub fn driven(&self) -> Driven {
        Driven {
            kill: self.killswitch().downgrade(),
            actors: Arc::downgrade(&self.actors),
        }
    }
}

impl Driven {
    pub(crate) fn take_over(&self, error: JsData) {
        let Some((kill, actors)) = self.kill.upgrade().zip(self.actors.upgrade()) else {
            return;
        };
        if kill.control.signals.completed.borrow().is_some() {
            return;
        }

        let group = AktorGroup {
            stop_on_drop: false,
            process: kill.control.process(),
            control: kill.control.clone(),
            member: kill.member,
            actors,
        };
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            OpeningThreadCrashed { error }
        )));
        group.abandon_start(GroupCreation);

        wasm_bindgen_futures::spawn_local(async move { shutdown::finish(&group).await });
    }
}

shows! {
    [] Driven;
}

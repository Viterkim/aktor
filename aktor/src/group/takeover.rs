use super::*;
use crate::{
    js::JsData,
    start_context::{GroupCreation, StartScope},
};
use er::*;

#[derive(Er)]
pub(crate) struct OpeningThreadCrashed {
    pub error: JsData,
}

impl WeakKill {
    pub(crate) fn take_over(&self, error: JsData) {
        let Some(kill) = self.upgrade() else {
            return;
        };
        let Some(actors) = kill.control.actors.upgrade() else {
            return;
        };
        if kill.control.has_joined() || kill.is_closed() {
            return;
        }

        let group = AktorGroup {
            stop_on_drop: false,
            process: kill.control.process(),
            control: kill.control.clone(),
            member: kill.member,
            actors,
        };
        kill.abandon_failure_callback();
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            OpeningThreadCrashed { error }
        )));
        group.abandon_start(GroupCreation);

        wasm_bindgen_futures::spawn_local(async move { shutdown::finish(&group).await });
    }
}

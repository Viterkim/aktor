use super::super::*;
use core::future::poll_fn;

impl Shared {
    pub fn outcome(&self) -> crate::OwnerOutcome {
        let completed = &self.completion;
        crate::OwnerOutcome {
            retirement: completed.exit.get(),
            init: completed.init.get(),
            ran_past_grace: completed.cut_call.get() || completed.ran_out.get(),
        }
    }
}

impl Completion {
    pub(crate) async fn observe(&self) -> Result<(), (OwnerError, ErSnapshot)> {
        let changed = self.changed.listen();
        let result = poll_fn(|cx| {
            changed.register(cx);
            self.result.get().map_or(Poll::Pending, Poll::Ready)
        })
        .await;

        let Err((error, report)) = result else {
            return Ok(());
        };

        let secondary = self.diagnostics.borrow();
        let report = if secondary.is_empty() {
            report.er_snapshot()
        } else {
            #[cfg(target_has_atomic = "ptr")]
            let tree = crate::AktorPhase::End
                .er_add(report.clone())
                .er_add(secondary.iter().cloned());
            #[cfg(not(target_has_atomic = "ptr"))]
            let tree = secondary.iter().fold(
                crate::AktorPhase::End.er_save("the first failure", report.er_snapshot()),
                |tree, error| tree.er_save("a later one", error.er_snapshot()),
            );
            tree.er_snapshot()
        };

        Err((*error, report))
    }
}

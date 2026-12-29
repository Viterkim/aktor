use super::*;

impl WireFailure {
    #[track_caller]
    pub fn new(cause: WorkerCause) -> Self {
        Self::from_tree(er_new!(cause))
    }

    #[cfg(aktor_worker_server)]
    #[track_caller]
    pub fn setup(source: impl Into<String>) -> Self {
        Self::from_tree(WorkerCause::Setup.er_save("what your `start` returned", source.into()))
    }

    #[track_caller]
    pub fn cleanup(source: impl Into<String>) -> Self {
        Self::from_tree(WorkerCause::Cleanup.er_save("what your `end` returned", source.into()))
    }

    pub(crate) fn failure(
        &self,
        source: crate::AktorFailureSource<()>,
    ) -> crate::AktorFailureInput {
        let failure = if self.report.is_empty() {
            source.er_add(self.cause.clone())
        } else {
            source.er_save("what the worker reported", &self.report)
        };
        crate::AktorFailureInput {
            known: self
                .panicked
                .as_ref()
                .map(|panic| Box::new((&**panic).into())),
            ..crate::AktorFailureInput::from_tree(failure)
        }
    }

    pub fn from_tree(tree: ErTree<WorkerCause>) -> Self {
        let panicked = tree.er_find().cloned().map(Box::new);
        let report = crate::report::text(tree.er_snapshot());
        Self {
            failure_id: None,
            cause: tree.top,
            data: None,
            report,
            panicked,
        }
    }
}

impl Crash {
    pub fn below(self, error: impl Into<ErTree<WorkerCause>>) -> ErTree<WorkerCause> {
        match self {
            Self::Panicked(panics) => error.into().er_add(panics),
            Self::Threw(report) => error.into().er_save("what JS threw in the worker", report),
        }
    }
}

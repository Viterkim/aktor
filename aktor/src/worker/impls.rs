use super::*;

impl Options {
    pub fn validate(&self) -> Result<(), crate::AktorSetupError> {
        if self.capacity == 0 || self.capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(crate::AktorSetupError::InvalidCapacity(self.capacity));
        }
        if self.max_outstanding_bytes == 0
            || self.max_outstanding_bytes > u32::MAX as usize
            || self.max_outstanding_bytes > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(crate::AktorSetupError::InvalidByteBudget(
                self.max_outstanding_bytes,
            ));
        }
        Ok(())
    }
}
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
impl WireFailure {
    pub fn new(cause: WorkerCause) -> Self {
        ErTree::from(WorkerError::new(cause)).into()
    }

    pub fn setup(source: impl Into<String>) -> Self {
        WorkerError::new(WorkerCause::Setup)
            .er_save("report", Into::<String>::into(source))
            .into()
    }

    #[cfg(feature = "wasm_browser_worker_server")]
    pub fn cleanup(source: impl Into<String>) -> Self {
        WorkerError::new(WorkerCause::Cleanup)
            .er_save("report", Into::<String>::into(source))
            .into()
    }

    pub(crate) fn failure(
        &self,
        name: String,
        phase: crate::AktorPhase,
    ) -> crate::AktorFailureInput {
        let source = crate::AktorFailureSource::Actor {
            id: (),
            name,
            kind: crate::AktorExecution::BrowserWebWorker,
            phase,
        };
        let failure = if self.report.is_empty() {
            source.er_add(self.error.clone())
        } else {
            source.er_save("worker", &self.report)
        };
        failure.into()
    }
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
impl From<ErTree<WorkerError>> for WireFailure {
    fn from(tree: ErTree<WorkerError>) -> Self {
        let report = crate::report::user_report(tree.er_snapshot());
        Self {
            error: WorkerError::new(tree.top.cause),
            report,
            failure_id: None,
        }
    }
}

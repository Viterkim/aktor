use super::*;

impl AktorWorkerOptions {
    pub fn validate(&self) -> Result<(), crate::AktorSetupError> {
        if self.max_outstanding_calls == 0
            || self.max_outstanding_calls > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(crate::AktorSetupError::InvalidCapacity(
                self.max_outstanding_calls,
            ));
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
        Self::from_tree(ErTree::from(WorkerError::new(cause)))
    }

    #[cfg(feature = "wasm_browser_worker_server")]
    pub fn setup(source: impl Into<String>) -> Self {
        Self::from_tree(WorkerError::new(WorkerCause::Setup).er_save("report", source.into()))
    }

    pub fn cleanup(source: impl Into<String>) -> Self {
        Self::from_tree(WorkerError::new(WorkerCause::Cleanup).er_save("report", source.into()))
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
        crate::AktorFailureInput::from_tree(failure)
    }

    pub fn from_tree(tree: ErTree<WorkerError>) -> Self {
        let (error, report) = tree.er_split();
        Self {
            error: WorkerError::new(error.cause),
            report,
            failure_id: None,
        }
    }
}

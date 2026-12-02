use super::super::*;

impl<E> OwnerError<E> {
    pub fn without_data(&self) -> OwnerError {
        match self {
            Self::Setup(_) => OwnerError::Setup(()),
            Self::SetupDiagnostic { id } => OwnerError::SetupDiagnostic { id: *id },
            Self::SetupPanic => OwnerError::SetupPanic,
            Self::Cleanup(_) => OwnerError::Cleanup(()),
            Self::CleanupFailure { id } => OwnerError::CleanupFailure { id: *id },
            Self::Runner => OwnerError::Runner,
            Self::Cancelled => OwnerError::Cancelled,
        }
    }

    pub(in crate::local) fn observed(self) -> Observed<E> {
        self.with_report(String::new())
    }

    pub(in crate::local) fn with_report(self, report: String) -> Observed<E> {
        let report = self.without_data().er_save("owner", report).into();

        (Rc::new(self), report)
    }
}

impl<E> Clone for SharedOwnerError<E> {
    fn clone(&self) -> Self {
        Self {
            cause: self.cause.clone(),
            later: self.later.clone(),
        }
    }
}
impl<E> SharedOwnerError<E> {
    pub(in crate::local) fn from_failure(
        (error, report): Observed<E>,
        secondary: &[OwnerFailure],
        later: &[Rc<OwnerError<E>>],
    ) -> (Self, ErSnapshot) {
        let report = if secondary.is_empty() {
            report.er_snapshot()
        } else {
            #[cfg(target_has_atomic = "ptr")]
            let tree = crate::AktorPhase::End
                .er_add(report)
                .er_add(secondary.iter().cloned());
            #[cfg(not(target_has_atomic = "ptr"))]
            let tree = secondary.iter().fold(
                crate::AktorPhase::End.er_save("owner", report.er_snapshot()),
                |tree, error| tree.er_save("teardown", error.er_snapshot()),
            );
            tree.er_snapshot()
        };

        (
            Self {
                cause: error,
                later: later.to_vec(),
            },
            report,
        )
    }

    pub fn without_data(self) -> OwnerError {
        self.cause.without_data()
    }
}

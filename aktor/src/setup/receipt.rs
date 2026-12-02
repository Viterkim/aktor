use super::*;
use crate::report::user_report;

pub fn failed<E: 'static>(
    failure: StartFailure<E>,
    report: crate::AktorShutdownReport,
) -> (AktorStartError<E>, String) {
    let rollback = crate::report::summary(&report, failure.top.failure_id);
    let source = report
        .failures
        .iter()
        .find(|row| Some(row.id) == failure.top.failure_id)
        .map(|row| row.source.clone());
    let failure = failure.er_add(source).er_add(rollback);
    let text = user_report(failure.er_snapshot());

    let error = match failure.top.init {
        Some(error) => AktorStartError::Initializer { error },
        None => AktorStartError::Failed,
    };
    (error, text)
}

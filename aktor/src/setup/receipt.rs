use super::*;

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
    let failure = failure.er_add(source.into_iter()).er_add(rollback);
    let text = failure.er_report();

    let error = match failure.top.init {
        Some(error) => AktorStartError::Initializer { error },
        None => AktorStartError::Failed,
    };
    (error, text)
}

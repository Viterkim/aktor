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
    let (failure, text) = failure
        .er_add(source.into_iter())
        .er_add(rollback)
        .er_split();

    let error = match failure.init {
        Some(error) => AktorStartError::Application(error),
        None => AktorStartError::Failed,
    };
    (error, text)
}

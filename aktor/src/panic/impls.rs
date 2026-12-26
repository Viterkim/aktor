use super::*;

impl Failure {
    pub(crate) fn push(&mut self, payload: Payload) {
        self.later.push(payload);
    }
}

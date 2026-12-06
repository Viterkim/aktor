use super::*;

impl Failure {
    pub(crate) fn push(&mut self, payload: Payload) {
        self.later.push(payload);
    }

    pub fn catch(first: &mut Option<Self>, action: impl FnOnce()) {
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(action)) {
            match first {
                Some(failure) => failure.push(payload),
                None => {
                    *first = Some(Self {
                        payload,
                        later: Vec::new(),
                    })
                }
            }
        }
    }

    pub fn resume(self) -> ! {
        if self.later.is_empty() {
            panic::resume_unwind(self.payload);
        }

        panic::resume_unwind(Box::new(self))
    }
}

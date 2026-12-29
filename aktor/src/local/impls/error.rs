use super::super::*;

impl OwnerError {
    pub(in crate::local) fn observed(self) -> Observed {
        self.with_report(String::new())
    }

    pub(in crate::local) fn with_report(self, report: String) -> Observed {
        (self, self.er_save("the actor's report", report).into())
    }
}

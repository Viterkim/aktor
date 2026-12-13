use super::*;
use crate::latest::WorkerSession;

macro_rules! session {
    ($target:ty, $($generics:tt)*) => {
        impl<'a, S, I, O, Role, Codec, T, $($generics)*> WorkerSession<S, I, O, Role, Codec>
            for &'a $target
        where
            H: 'a,
            &'a H: WorkerSession<S, I, O, Role, Codec, Results = T>,
            T: RunnerStream<Item = O>,
        {
            type Sender = <&'a H as WorkerSession<S, I, O, Role, Codec>>::Sender;
            type Results = AktorLatestResults<Result<O, AktorRunnerEnded>>;

            fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
                let (sender, results) = WorkerSession::open_session(self.target(), operation);
                (sender, results.into_runner())
            }
        }
    };
}
runner_targets!(session);

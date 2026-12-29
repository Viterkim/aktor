mod impls;

use super::*;
use crate::latest::Factory;

pin_project_lite::pin_project! {
    // Never impl `IntoFuture` here. With two impls rustc blames an `Rc` in a task call on "not a future".
    #[must_use = "await the call, push it, or make a latest session"]
    pub struct AktorCall<T, I, R: Request, L = ()> {
        #[pin]
        call: R::Call<T, I>,
        factory: L,
    }
}

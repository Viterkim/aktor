mod impls;

use super::*;
use crate::latest::Factory;

pin_project_lite::pin_project! {
    // Never give this its own `IntoFuture`. rustc then tries std's impl for futures too, and all you hear about
    // an `Rc` in a task call is that it "is not a future".
    #[must_use = "await the call, push it, or make a latest session"]
    pub struct AktorCall<T, I, R: Request, L = ()> {
        #[pin]
        call: R::Call<T, I>,
        factory: L,
    }
}

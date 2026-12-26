mod impls;

use super::*;
use crate::call::Names;

// Keep this alone in its module like `AktorCall`, it names the future of the function's body too.
#[doc(hidden)]
#[derive(Debug)]
pub struct Open<'f, Lease: 'f, Types: ?Sized> {
    lease: PhantomData<fn(Lease) -> &'f ()>,
    types: PhantomData<Types>,
}

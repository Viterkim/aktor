mod impls;

use super::*;
use crate::call::Names;

// Keep `Open` in its own module like `AktorCall`. Naming the future forces a rebuild when the body changes.
#[doc(hidden)]
#[derive(Debug)]
pub struct Open<'f, Lease: 'f, Types: ?Sized> {
    lease: PhantomData<fn(Lease) -> &'f ()>,
    types: PhantomData<Types>,
}

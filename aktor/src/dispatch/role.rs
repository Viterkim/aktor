use super::*;

/// The impls leave `Actual` open until rustc knows the handle. Otherwise a wrong role comes out as
/// "can't run this function" and nothing about roles.
#[doc(hidden)]
pub trait SameRole<Kind, Declared, Actual> {}

#[doc(hidden)]
#[derive(Debug)]
pub struct Without;

#[doc(hidden)]
#[derive(Debug)]
pub struct With<Role>(core::marker::PhantomData<Role>);

#[doc(hidden)]
pub trait Declared {
    type Role;
}
impl Declared for Without {
    type Role = ();
}
impl<Role> Declared for With<Role> {
    type Role = Role;
}

#[doc(hidden)]
pub trait HandleMode {}
impl HandleMode for OnHandle {}

impl<T, D: Declared> SameRole<Native, D, D::Role> for T {}
impl<T, D: Declared> SameRole<Borrowed, D, D::Role> for T {}
impl<T, Mode: HandleMode, D: Allows<Actual>, Actual> SameRole<Native<Mode>, D, Actual> for T {}
impl<T, D: Allows<Actual>, Actual> SameRole<Remote, D, Actual> for T {}

#[doc(hidden)]
pub trait Allows<Actual> {}
impl<Actual: NoRole> Allows<Actual> for Without {}
impl<Actual: HasRole<Role>, Role> Allows<Actual> for With<Role> {}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this function has no role and this actor has the role `{Self}`",
    label = "this actor has the role `{Self}`",
    note = "Put `role = {Self}` in the function's #[aktor(..)], or pass an actor without a role."
)]
pub trait NoRole {}
impl NoRole for () {}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this function has the role `{Role}` and this actor has the role `{Self}`",
    label = "this actor has the role `{Self}`",
    note = "Pass an actor you started with the role `{Role}`, or change the role in the function's #[aktor(..)]. `()` means it has none."
)]
pub trait HasRole<Role> {}
impl<Role> HasRole<Role> for Role {}

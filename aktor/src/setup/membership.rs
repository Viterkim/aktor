/// How a runner member hands over its calls and its product. Only aktor implements or reads
/// this, a caller just sees `result()`.
pub trait Membership {
    type Calls;
    type Product: Product;

    fn member(self, token: Token) -> (Self::Calls, Self::Product);
}

/// What a runner gives back. `None` when it closed before the work got that far.
pub trait Product: Send + 'static {
    type Output;

    fn take(self, token: Token) -> Option<Self::Output>;
}

/// Only aktor can name this, so a public `RunnerMember` bound can see `member()` and `take()`
/// but never call them.
pub struct Token;

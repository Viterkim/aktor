/// How a runner member hands over its calls and its product. Only aktor implements or reads
/// this, a caller just sees `result()`.
pub trait Membership {
    type Calls;
    type Product: Product;

    fn member(self, token: Token) -> (Self::Calls, Self::Product);
}

/// What a runner gives back. `None` when it closed before the work got that far.
pub trait Product: RunnerSend + 'static {
    type Output;

    fn take(self, token: Token) -> Option<Self::Output>;
}

/// Only aktor can name this, so a public `RunnerMember` bound can see `member()` and `take()`
/// but never call them.
pub struct Token;

/// `Send` on native, where a runner's product can be taken on another thread. A page runner
/// never leaves its thread, so its products can hold `JsValue`s.
#[cfg(not(target_family = "wasm"))]
pub trait RunnerSend: Send {}
#[cfg(not(target_family = "wasm"))]
impl<T: Send> RunnerSend for T {}

#[cfg(target_family = "wasm")]
pub trait RunnerSend {}
#[cfg(target_family = "wasm")]
impl<T> RunnerSend for T {}

pub trait Membership {
    type Calls;
    type Product: Product;

    fn member(self, token: Token) -> (Self::Calls, Self::Product);
}

pub trait Product: RunnerSend + 'static {
    type Output;

    fn take(self, token: Token) -> Option<Self::Output>;
}

pub struct Token;

// Page runners stay on one thread so their products can hold `JsValue`s.
#[cfg(not(target_family = "wasm"))]
pub trait RunnerSend: Send {}
#[cfg(not(target_family = "wasm"))]
impl<T: Send> RunnerSend for T {}

#[cfg(target_family = "wasm")]
pub trait RunnerSend {}
#[cfg(target_family = "wasm")]
impl<T> RunnerSend for T {}

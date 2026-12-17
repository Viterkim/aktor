pub trait Membership {
    type Calls;
    type Product: Product;

    fn member(self, token: Token) -> (Self::Calls, Self::Product);
}

pub trait Product: RunnerSend + 'static {
    type Output;
    type Error;

    fn take(self, token: Token) -> Result<Option<Self::Output>, Self::Error>;
}

pub struct Token;

#[cfg(not(target_family = "wasm"))]
pub trait RunnerSend: Send {}
#[cfg(not(target_family = "wasm"))]
impl<T: Send> RunnerSend for T {}

#[cfg(target_family = "wasm")]
pub trait RunnerSend {}
#[cfg(target_family = "wasm")]
impl<T> RunnerSend for T {}

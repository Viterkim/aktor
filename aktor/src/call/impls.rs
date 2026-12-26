use super::*;

#[cold]
fn polled() -> ! {
    panic!("this call was already polled")
}

impl<T, I, R> Built<T, I, R> {
    #[inline(always)]
    pub fn new(parts: Parts<T, I>, request: RequestFn<T, I, R>) -> Self {
        Self { parts, request }
    }

    // With a plain `inline` rustc sees too late which function this is, and a call on the state costs twice as much.
    #[inline(always)]
    pub fn request(self) -> R {
        let Parts {
            target,
            input,
            operation,
        } = self.parts;
        (self.request)(target, input, operation)
    }
}

impl<T, I, R: Request> Unpin for Unsent<T, I, R> {}
impl<T, I, R: Request> From<Built<T, I, R>> for Unsent<T, I, R> {
    #[inline(always)]
    fn from(call: Built<T, I, R>) -> Self {
        Self::Built {
            parts: Some(call.parts),
            request: call.request,
        }
    }
}
impl<T, I, R: Request> Unsent<T, I, R> {
    #[inline(always)]
    pub fn built(self) -> Built<T, I, R> {
        match self {
            Self::Built {
                parts: Some(parts),
                request,
            } => Built { parts, request },
            Self::Built { parts: None, .. } | Self::Sent(_) => polled(),
        }
    }
}
impl<T, I, R: Start> Future for Unsent<T, I, R> {
    type Output = <R::Sent as Future>::Output;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Self::Built { parts, request } = this
            && let Some(parts) = parts.take()
        {
            let call = Built {
                parts,
                request: *request,
            };
            *this = Self::Sent(call.request().start_polled(cx));
        }

        match this {
            Self::Sent(request) => Pin::new(request).poll(cx),
            Self::Built { .. } => polled(),
        }
    }
}

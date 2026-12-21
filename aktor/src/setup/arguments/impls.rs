use super::*;

#[cfg(any(aktor_dedicated, feature = "bevy"))]
impl<F: FnOnce() -> Fut, Fut: Future> CallStart<()> for F {
    type Future = Fut;

    fn call(self, (): ()) -> Fut {
        self()
    }
}

impl<F: AsyncFnOnce() -> O, O> LocalStart<()> for F {
    type Output = O;

    async fn local_call(self, (): ()) -> O {
        self().await
    }
}

macro_rules! arguments {
    ($($handle:ident $value:ident),+) => {
        #[cfg(any(aktor_dedicated, feature = "bevy"))]
        impl<F, Fut, $($handle),+> CallStart<($($handle,)+)> for F
        where
            F: FnOnce($($handle),+) -> Fut,
            Fut: Future,
        {
            type Future = Fut;

            fn call(self, ($($value,)+): ($($handle,)+)) -> Fut {
                self($($value),+)
            }
        }

        impl<F, O, $($handle),+> LocalStart<($($handle,)+)> for F
        where
            F: AsyncFnOnce($($handle),+) -> O,
        {
            type Output = O;

            async fn local_call(self, ($($value,)+): ($($handle,)+)) -> O {
                self($($value),+).await
            }
        }
    };
}

arguments!(A a);
arguments!(A a, B b);
arguments!(A a, B b, C c);
arguments!(A a, B b, C c, D d);
arguments!(A a, B b, C c, D d, E e);
arguments!(A a, B b, C c, D d, E e, F1 f);
arguments!(A a, B b, C c, D d, E e, F1 f, G g);

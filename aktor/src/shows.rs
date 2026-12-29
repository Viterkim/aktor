/// A derive would ask for `S: Debug` and print what's in the actor or the slot.
macro_rules! shows {
    ($(
        [$($bounds:tt)*] $name:ident $(<$($argument:tt),+>)?
        $(($this:ident => $($field:ident: $value:expr),+))?;
    )+) => {$(
        impl<$($bounds)*> ::core::fmt::Debug for $name $(<$($argument),+>)? {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                $(let $this = self;)?

                formatter
                    .debug_struct(stringify!($name))
                    $($(.field(stringify!($field), &$value))+)?
                    .finish_non_exhaustive()
            }
        }
    )+};
}

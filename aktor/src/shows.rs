/// Deriving `Debug` would require `S: Debug` and print the actor state or slot contents.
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

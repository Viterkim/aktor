# aktor-macros

Macros for [Aktor](https://docs.rs/aktor/latest/aktor/), you use this through the `aktor` crate.

```rust
#[aktor]
fn add(count: &mut u32, amount: u32) -> u32 {
    *count += amount;

    *count
}
```

Pass a handle to queue the call or a state reference to run it here. Both `fn` and `async fn` need `.await`.

[Aktor README](https://github.com/Viterkim/aktor#readme)

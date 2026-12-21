# Performance

This probably doesn't matter for your app (your SQL query or network call is way slower than a channel send), it's still fun to see what the overhead actually is.

The native timings use one caller on a Core Ultra 9 285H running Linux (caller and owner sharing one core in the round trip benchmarks). You can run them yourself from [extras](../../extras/README.md).

## Direct state

When you already have the state, `step(&mut state, work).await` runs the call on it without allocating.

```text
Handwritten function        0.3 ns     0 allocations
step                        2.4 ns     0 allocations
```

## Native tasks

Each measurement covers one call and reply on an empty counter.

```text
Handwritten local task      176 ns     1 allocation
Handwritten task            177 ns     1 allocation
Aktor TokioLocal            199 ns     2 allocations
Aktor TokioTask             226 ns     2 allocations
Actify                      227 ns     4 allocations
Aktor TokioTask runner      279 ns     2 allocations
Kameo                       375 ns     5 allocations
```

## Dedicated threads

```text
Handwritten thread         1.62 µs
Aktor TokioThread          1.75 µs
Aktor StdThread            1.78 µs
```

## Browser workers

One round trip in Chromium 153. With shared Wasm memory you get the very same `Vec` allocation back. The other workers have their own heaps, so their times include moving the data between them.

### 1 MiB bytes

```text
Shared Wasm thread        0.007 ms
pakke                     0.308 ms
Leptos transferable       1.154 ms
Leptos                    3.007 ms
Gloo                      3.018 ms
Yew                       3.125 ms
```

With Leptos transferable the buffer moves without a copy. You still copy the Rust bytes in and out of it on both sides.

### 10,485 records

Each record has an ID and two strings.

```text
Shared Wasm thread        0.009 ms
pakke                     1.576 ms
Gloo                      3.219 ms
Yew                       3.251 ms
Leptos                   24.330 ms
```

### 8 bytes

9 µs on the shared Wasm thread, 15 to 28 µs for the others in varying order.

## aktor-remote

An 8 byte echo on loopback took 6.8 µs over TCP and 5.5 µs over a Unix socket. A 2 MiB patterned echo over TCP took 2.3 ms round trip on one core.

## Versions

Actify 0.9.1, Kameo 0.22.2, gloo-worker 0.7.0, yew-agent 0.5.0 and leptos_workers 0.3.0.

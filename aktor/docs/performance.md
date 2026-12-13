# Performance

This probably doesn't matter for your app (your SQL query or network call is way slower than a channel send), it's still fun to see what the overhead actually is.

The native timings use one caller on a Core Ultra 9 285H running Linux (caller and owner sharing one core in the round trip benchmarks). You can run them yourself from [extras](../../extras/README.md).

## Direct state

When you already have the state, `step(&mut state, work).await` runs the call on it without allocating.

```text
Handwritten function        0.4 ns     0 allocations
step                        2.6 ns     0 allocations
```

## Native tasks

Each measurement covers one call and reply on an empty counter.

```text
Handwritten task            177 ns     1 allocation
Handwritten local task      178 ns     1 allocation
Aktor TokioLocal            203 ns     3 allocations
Aktor TokioTask             223 ns     2 allocations
Actify                      228 ns     4 allocations
Kameo                       377 ns     5 allocations
```

Casting counter increments to a `TokioTask` took 111 ns each, with a queue of 100 that keeps filling up. A cast that finds room needs one allocation.

## Dedicated threads

```text
Handwritten thread         1.64 µs
Aktor TokioThread          1.79 µs
Aktor StdThread            1.81 µs
```

## Browser workers

In Chromium 153, one caller sends owned Rust data to a worker and gets it back. The shared Wasm thread can hand back the very same `Vec` allocation. The other workers have their own heaps, so their times include moving the data between them.

### 1 MiB bytes

```text
Shared Wasm thread        0.009 ms
AktorData                 0.249 ms
Leptos transferable       1.431 ms
Gloo                      3.288 ms
Leptos                    3.471 ms
Yew                       3.484 ms
```

Leptos transferable hands the buffer over without a copy, but the Rust bytes still get copied in and out of it on both sides.

### 10,485 records

Each record has an ID and two strings.

```text
Shared Wasm thread        0.009 ms
AktorData                 1.596 ms
Gloo                      3.253 ms
Yew                       3.478 ms
Leptos                   23.747 ms
```

### 8 bytes

7 µs on the shared Wasm thread, and somewhere from 13 to 28 µs for all the others. Which of them is fastest changes from run to run.

## AktorData

Encode and decode are CPU time per value, sorted by the two together.

```text
1,000 users          Bytes       Encode       Decode
bitcode             35,481      9.07 µs    59.07 µs
wincode             81,401     10.02 µs    65.26 µs
rkyv                80,024     20.51 µs    60.50 µs
AktorData           42,018     17.73 µs    72.39 µs
Postcard            42,018     17.39 µs    74.40 µs
bincode             42,646     18.88 µs    83.80 µs
Müsli               51,018     16.13 µs   106.03 µs

4,096 booleans       Bytes       Encode       Decode
bitcode                516      0.16 µs     0.22 µs
wincode              4,104      0.04 µs     0.42 µs
AktorData              515      0.22 µs     0.29 µs
rkyv                 4,104      0.05 µs     0.59 µs
bincode              4,099      1.54 µs     2.31 µs
Postcard             4,098      1.65 µs     2.30 µs
Müsli                4,098      1.65 µs     5.54 µs

4,096 signed bytes   Bytes       Encode       Decode
wincode              4,104      0.05 µs     0.04 µs
AktorData            4,098      0.07 µs     0.05 µs
rkyv                 4,104      0.09 µs     0.04 µs
bitcode              4,101      0.24 µs     0.05 µs
Müsli                4,098      1.68 µs     1.55 µs
bincode              4,099      1.54 µs     2.31 µs
Postcard             4,098      1.67 µs     2.30 µs

4,096 f64s           Bytes       Encode       Decode
wincode             32,776      0.44 µs     0.46 µs
AktorData           32,771      0.47 µs     0.45 µs
rkyv                32,776      0.46 µs     0.48 µs
bitcode             32,773      0.97 µs     0.49 µs
bincode             32,771      2.23 µs     3.03 µs
Postcard            32,770      2.59 µs     3.64 µs
Müsli               36,858     15.17 µs    24.97 µs
```

Müsli also writes down which field is which, so old data still reads after you add an optional field.

## aktor-remote

An 8 byte echo on loopback took 8.6 µs over TCP and 6.0 µs over a Unix socket. A 2 MiB patterned echo over TCP took 2.0 ms round trip on one core.

## Versions

Actify 0.9.1, Kameo 0.22.2, gloo-worker 0.7.0, yew-agent 0.5.0, leptos_workers 0.3.0, bincode 2.0.1, bitcode 0.6.9, Müsli 0.2.1 (storage), Postcard 1.2.0, rkyv 0.8.18 and wincode 0.6.3.

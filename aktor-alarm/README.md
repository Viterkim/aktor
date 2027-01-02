# aktor-alarm

`thread::park_timeout` can leave you waiting for the next 15.6 ms tick on Windows. `Alarm` uses a high resolution timer and you can wake the thread early with `ring()`.

[Aktor](https://docs.rs/aktor/latest/aktor/) uses it for `aktor_latest` and bells. The Windows calls live here so aktor can keep `#![deny(unsafe_code)]`.

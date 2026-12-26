# aktor-alarm

`thread::park_timeout` wakes up on Windows' 15.6 ms tick. An `Alarm` sleeps until the time you gave it, and `ring()` from another thread ends the sleep early.

[Aktor](https://docs.rs/aktor/latest/aktor/) uses it for the waits on slots and bells, it's its own crate because aktor has no `unsafe`.

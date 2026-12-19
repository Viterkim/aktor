# aktor-data

You can send Rust values in Aktor's binary format without pulling in actors or an async runtime.

```toml
[dependencies]
aktor-data = "0.0.18"
```

```rust
use aktor_data::{AktorData, decode, encode};

#[derive(AktorData)]
struct Player {
    #[aktor(max_len = 32)]
    name: String,
    score: u32,
}

let player = Player { name: "Liv".into(), score: 42 };
let bytes = encode(&player)?;
let player = decode::<Player>(&bytes)?;
```

Both sides need the same version of your types and of `aktor-data`. There are no field names in the bytes, so if one side swaps two fields you can get the wrong values without an error.

`max_len` rejects a name longer than 32 bytes on the way out and on the way in. On a vector it counts elements. When a field fails, you get `(DataError, String)` with the field name in the report.

A few bytes can describe a huge collection, so the decoder also limits how much memory it can use based on the size of the input.

Enable `arrayvec` for `ArrayVec` and `ArrayString`, or `uuid` for `Uuid`.

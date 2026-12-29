use aktor_checks::Result;
use er::*;
use std::{env, fs};
use wasmi::{Engine, Linker, Module, Store};

fn check() -> Result<()> {
    let path = env::args_os().nth(1).ok_or("usage: wasm MODULE.wasm")?;
    let engine = Engine::default();
    let module = Module::new(&engine, &fs::read(path)?)?;

    if module.imports().next().is_some() {
        return Err("plain Wasm module unexpectedly requires host imports".into());
    }

    let linker = Linker::<()>::new(&engine);

    for _ in 0..4 {
        let mut store = Store::new(&engine, ());
        let instance = linker.instantiate_and_start(&mut store, &module)?;

        let mut seed = [0; 16];
        getrandom::fill(&mut seed)?;
        let producer = (
            i64::from_le_bytes(seed[..8].try_into()?),
            i64::from_le_bytes(seed[8..].try_into()?),
        );

        let check = instance.get_typed_func::<(i64, i64), i32>(&store, "aktor_check")?;
        for _ in 0..8 {
            let outcome = check.call(&mut store, producer)?;

            if outcome != 0 {
                return Err(format!("aktor_check returned {outcome}").into());
            }
        }
    }

    println!("Wasmi: 32 actor call/cleanup cycles, four instances, no host imports.");
    Ok(())
}

fn main() -> ErMain {
    check().er(())?;
    Ok(())
}

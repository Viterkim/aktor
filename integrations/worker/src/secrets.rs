use aktor::*;
use er::*;
use wasm_bindgen::prelude::*;

#[derive(Clone, PartialEq, Debug, Pak)]
#[pak(secret)]
struct Key([u8; 8]);

#[derive(Pak, Er)]
struct VaultErr {
    #[er(fmt_skip)]
    #[pak(secret)]
    key: Key,
}

#[derive(Pak)]
pub struct Config {
    #[pak(secret)]
    key: Key,
    fail: bool,
}

#[aktor(worker)]
struct Vault;
impl AktorWebWorkerContract for Vault {
    type Config = Config;
    type Start = AktorWebWorkerStart::TryOpened<Key, VaultErr>;
}

#[aktor(worker)]
async fn swap(_: &Vault, key: Key) -> Key {
    Key(key.0.map(|byte| byte ^ 1))
}

#[aktor(worker)]
async fn reveal(_: &Vault) -> Option<Key> {
    Some(Key(*b"SECRET-7"))
}

#[aktor(worker)]
async fn plain(_: &Vault, name: String) -> String {
    name
}

#[cfg(feature = "worker")]
#[wasm_bindgen]
pub async fn start_secret_worker() -> Result<(), JsValue> {
    let start = async |config: Config| {
        if config.fail {
            return Err((VaultErr::new(Key(*b"SECRET-3")), String::from("said no")));
        }

        Ok(AktorOpened {
            state: Vault,
            opened: Key(*b"SECRET-2"),
        })
    };

    let served = aktor_serve::<Vault>(AktorServe { start, end: () }).await;
    match served {
        Err((_, report)) if !report.contains("said no") => Err(report.into()),
        Ok(()) | Err(_) => Ok(()),
    }
}

#[cfg(feature = "page")]
#[wasm_bindgen]
pub async fn secret_check(url: String) -> Result<(), JsValue> {
    use std::time::Duration;

    let open = |fail| {
        let config = Config {
            key: Key(*b"SECRET-1"),
            fail,
        };
        let vault = crate::worker_setup::<Vault>("vault", &url, config);
        crate::open_worker(vault, Duration::from_secs(5), |_| {})
    };

    let app = open(false).await.er_report()?;
    let (vault, opened) = &*app;
    assert_eq!(*opened, Key(*b"SECRET-2"));

    assert_eq!(plain(vault, "visible-1".into()).await, "visible-1");
    assert_eq!(swap(vault, Key(*b"SECRET-4")).await, Key(*b"RDBSDU,5"));
    assert_eq!(reveal(vault).await, Some(Key(*b"SECRET-7")));

    let (sender, mut results) = swap::latest(vault);
    sender.send(Key(*b"SECRET-5"));
    assert_eq!(results.next().await, Some(Key(*b"RDBSDU,4")));
    drop(sender);
    app.close_now().await.er_report()?;

    match open(true).await {
        Err((AktorStartError::Failed(error), _)) => {
            assert_eq!(error.key, Key(*b"SECRET-3"));
        }
        Err((_, report)) => return Err(report.into()),
        Ok(_) => return Err("a vault that said no is open".into()),
    }
    Ok(())
}

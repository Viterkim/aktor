use super::*;
use crate::group::JsThrown;
use rusqlite::OptionalExtension;
use sqlite_wasm_vfs::sahpool::{OpfsSAHError, OpfsSAHPoolUtil};
use std::cell::RefCell;

#[wasm_bindgen(inline_js = "
export function hold_sqlite() {
    return new Promise(resolve => {
        const gate = new BroadcastChannel('aktor-sqlite');
        gate.onmessage = () => {
            gate.close();
            resolve();
        };
        gate.postMessage('held');
    });
}
")]
extern "C" {
    pub fn hold_sqlite() -> js_sys::Promise;
}

#[aktor]
pub async fn timer(_: &Connection, millis: Rc<u32>) -> u32 {
    gloo_timers::future::TimeoutFuture::new(*millis).await;

    *millis
}

#[derive(Er)]
pub enum CloseErr {
    Database,
    Storage,
}
fn close_database(db: Connection, pool: &OpfsSAHPoolUtil) -> ErResult<(), CloseErr> {
    let close = match db.close() {
        Ok(()) => Ok(()),
        Err((db, error)) => {
            drop(db);
            Err(er_new!(CloseErr::Database, error))
        }
    };
    let pause = pool.pause().er(CloseErr::storage);
    match (close, pause) {
        (Ok(()), result) => result,
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(pause)) => Err(error.er_add(pause)),
    }
}

#[derive(Er)]
enum OpenErr {
    Busy,
    Storage,
    Database,
    Schema,
}
#[derive(Er)]
struct ReadStorageName {
    thrown: JsThrown,
}

async fn open_database() -> ErResult<(Connection, OpfsSAHPoolUtil, Opened), OpenErr> {
    let pool = sqlite_wasm_vfs::sahpool::install::<sqlite_wasm_rs::WasmOsCallback>(
        &sqlite_wasm_vfs::sahpool::OpfsSAHPoolCfg::default(),
        true,
    )
    .await;
    let pool = match pool {
        Ok(pool) => pool,
        Err(error) => {
            if let OpfsSAHError::Opfs { value, .. } = &error {
                match js_sys::Reflect::get(value, &JsValue::from_str("name")) {
                    Ok(name)
                        if name.as_string().as_deref() == Some("NoModificationAllowedError") =>
                    {
                        er_bail!(OpenErr::Busy, error);
                    }
                    Err(thrown) => {
                        return Err(er_new!(OpenErr::Storage, error).er_add(er_new!(
                            ReadStorageName {
                                thrown: thrown.into()
                            }
                        )));
                    }
                    Ok(_) => {}
                }
            }
            er_bail!(OpenErr::Storage, error);
        }
    };

    let setup = (|| -> ErResult<(Connection, Opened), OpenErr> {
        let db = Connection::open("preferences.sqlite").er(OpenErr::database)?;

        db.execute(
            "CREATE TABLE IF NOT EXISTS preferences(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            [],
        )
        .er(OpenErr::schema)?;

        let volume = db
            .query_row(
                "SELECT value FROM preferences WHERE key = 'volume'",
                [],
                |row| row.get(0),
            )
            .optional()
            .er(OpenErr::database)?;
        Ok((db, Opened { volume }))
    })();
    match setup {
        Ok((db, opened)) => Ok((db, pool, opened)),
        Err(error) => match pool.pause().er(OpenErr::storage) {
            Ok(()) => Err(error),
            Err(pause) => Err(error.er_add(pause)),
        },
    }
}

#[wasm_bindgen]
pub async fn start_worker() -> Result<(), JsValue> {
    worker::serve_setup::<Database>(|()| {
        let pool = Rc::new(RefCell::new(None));
        let opened = pool.clone();
        AktorServe {
            start: AktorStart::TryOpened(async move || {
                let (db, owner, ready) = open_database().await.er_with(|err| match err {
                    OpenErr::Busy => DatabaseError::Busy,
                    OpenErr::Storage | OpenErr::Database | OpenErr::Schema => DatabaseError::Open,
                })?;
                *opened.borrow_mut() = Some(owner);
                Ok::<_, (DatabaseError, String)>(AktorReady { state: db, ready })
            }),
            end: move |db: Connection| close_database(db, &pool.take().unwrap()).er_split(),
        }
    })
    .await?;

    Ok(())
}

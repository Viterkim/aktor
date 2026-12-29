use aktor::*;
use er::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process,
    time::Duration,
};
use tokio::{
    runtime::Handle,
    sync::mpsc::{UnboundedSender, unbounded_channel},
    time::sleep,
};

#[derive(Pak, Clone, Default, PartialEq)]
struct Saved {
    bans: BTreeSet<String>,
    keys: BTreeMap<String, u64>,
}

struct Lobby {
    saved: Saved,
    sent: Saved,
    revision: u64,
    written_revision: u64,
    retry_at: Option<AktorInstant>,

    clients: BTreeMap<String, UnboundedSender<String>>,
    pending: Vec<Reply>,
    disk: AktorLatestOf<save>,
}

struct Reply {
    to: String,
    message: String,
    after_save: Option<u64>,
}

#[derive(Er)]
struct Banned;

#[aktor]
fn join(lobby: &mut Lobby, name: String, to: UnboundedSender<String>) -> ErResult<(), Banned> {
    if lobby.saved.bans.contains(&name) {
        er_bail!(Banned);
    }

    lobby.clients.insert(name, to);
    Ok(())
}

#[aktor]
fn ban(lobby: &mut Lobby, name: String) {
    lobby.saved.bans.insert(name);
}

#[aktor]
fn new_key(lobby: &mut Lobby, name: String) {
    let key = lobby.saved.keys.entry(name.clone()).or_default();
    *key += 1;

    lobby.pending.push(Reply {
        to: name,
        message: format!("your key is {key}"),
        after_save: None,
    });
}

#[aktor]
fn save_finished(lobby: &mut Lobby, result: ErResult<u64, WriteErr>) {
    match result {
        Ok(revision) => lobby.written_revision = revision,
        Err(error) => {
            println!("Not saved, trying again: {}", error.er_report());
            lobby.retry_at = Some(AktorInstant::now() + Duration::from_millis(100));
        }
    }
}

#[aktor]
fn retry_pending(lobby: &Lobby) -> bool {
    lobby.retry_at.is_some()
}

fn settle(lobby: &mut Lobby) -> AktorNext {
    let bans = &lobby.saved.bans;
    lobby.clients.retain(|name, _| !bans.contains(name));

    let retry = lobby.retry_at.is_some_and(|at| at <= AktorInstant::now());
    if lobby.saved != lobby.sent || retry {
        lobby.sent = lobby.saved.clone();
        lobby.revision += 1;
        lobby.retry_at = None;
        lobby.disk.send(lobby.revision, lobby.saved.clone());
    }

    for reply in &mut lobby.pending {
        reply.after_save.get_or_insert(lobby.revision);
    }

    let written = lobby.written_revision;
    let ready = |reply: &mut Reply| reply.after_save.is_some_and(|revision| revision <= written);
    for reply in lobby.pending.extract_if(.., ready) {
        if let Some(to) = lobby.clients.get(&reply.to) {
            let _ = to.send(reply.message);
        }
    }

    match lobby.retry_at {
        Some(at) => AktorNext::At(at),
        None => AktorNext::AfterCall,
    }
}

struct Disk {
    file: PathBuf,
    unsaved: Option<Saved>,
    saved_tx: AktorSlotWriter<ErResult<u64, WriteErr>>,
}

#[aktor]
fn save(disk: &mut Disk, revision: u64, newest: Saved) {
    let written = write(&disk.file, &newest);

    disk.unsaved = written.is_err().then_some(newest);
    disk.saved_tx.send(written.map(|()| revision));
}

#[derive(Er)]
struct WriteErr(&'static str);
fn write(file: &Path, saved: &Saved) -> ErResult<(), WriteErr> {
    // save_file creates the directory. We need the first write to fail.
    let bytes = pakke::encode(saved).er("encode")?;
    let temp_path = file.with_extension("new");

    let mut temp = fs::File::create(&temp_path).er("create the new file")?;
    temp.write_all(&bytes).er("write")?;
    temp.sync_all().er("flush")?;

    fs::rename(temp_path, file).er("replace the old file")
}

#[derive(Er)]
struct ReadErr;
fn read(file: &Path) -> ErResult<Saved, ReadErr> {
    match fs::read(file) {
        Ok(bytes) => pakke::decode(&bytes).er(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Saved::default()),
        Err(error) => Err(error.er(())),
    }
}

#[derive(Er)]
struct CloseDiskErr;
fn close_disk(disk: Disk) -> ErResult<(), CloseDiskErr> {
    match &disk.unsaved {
        Some(newest) => write(&disk.file, newest).er(()),
        None => Ok(()),
    }
}

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting, file: PathBuf) -> ErResult<Aktor<Lobby>, BootErr> {
    let saved = read(&file).er(())?;
    let (saved_tx, mut results) = aktor_slot();

    let disk = AktorNew {
        name: "disk".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || Disk {
            file,
            unsaved: None,
            saved_tx,
        }),
        end: close_disk,
    };
    let disk = app.start(disk, ()).await;
    let (disk, _) = save::latest(&disk);

    let lobby = AktorNew {
        name: "lobby".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || Lobby {
            sent: saved.clone(),
            saved,
            revision: 0,
            written_revision: 0,
            retry_at: None,
            clients: BTreeMap::new(),
            pending: Vec::new(),
            disk,
        }),
        end: (),
    }
    .hooks(AktorHooks {
        turn: Some(settle),
        ..AktorHooks::NONE
    });
    let lobby = app.start(lobby, ()).await;

    let updates = lobby.clone();
    aktor_task(
        app,
        AktorTaskSetup {
            name: "save results".into(),
            kind: AktorTaskKind::Tokio(Handle::current()),
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| {
            while let AktorWait::Ready(result) = results.next().await {
                save_finished(&updates, result).await;
            }
        },
        |_| {},
    );

    Ok(lobby)
}

#[tokio::main]
async fn main() -> ErMain {
    let folder = env::temp_dir().join(format!("aktor-lobby-{}", process::id()));
    let file = folder.join("lobby");

    let app = aktor_main(AktorMainSetup {
        start: {
            let file = file.clone();
            async move |app: &AktorMainStarting| boot(app, file).await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                eprintln!("{report}")
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er(())?;

    let (to_katten, mut katten) = unbounded_channel();
    let (to_bingo, mut bingo) = unbounded_channel();
    join(&app, "Katten".into(), to_katten).await.er(())?;
    join(&app, "BingoManden".into(), to_bingo).await.er(())?;

    new_key(&app, "Katten".into()).await;
    ban(&app, "BingoManden".into()).await;
    assert_eq!(bingo.recv().await, None);

    while !retry_pending(&app).await {
        sleep(Duration::from_millis(1)).await;
    }
    assert!(katten.try_recv().is_err());

    fs::create_dir(&folder).er(())?;
    assert_eq!(katten.recv().await.as_deref(), Some("your key is 1"));
    assert_eq!(read(&file).er(())?.keys["Katten"], 1);

    drop(ban(&app, "HaandboldFuglen".into()).push());
    assert!(app.close_now().await.is_ok());
    assert!(read(&file).er(())?.bans.contains("HaandboldFuglen"));

    fs::remove_dir_all(folder).er(())?;
    println!("Everything was saved");
    Ok(())
}

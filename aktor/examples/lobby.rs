use aktor::*;
use er::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs, io,
    path::{Path, PathBuf},
    process,
    time::Duration,
};
use tokio::{
    runtime::Handle,
    sync::mpsc::{UnboundedSender, unbounded_channel},
    time::sleep,
};

/// What's still there after a restart.
#[derive(Pak, Clone, Default, PartialEq)]
struct Saved {
    bans: BTreeSet<String>,
    keys: BTreeMap<String, u64>,
}

struct Lobby {
    saved: Saved,
    /// What the disk got last, and the number of that save.
    sent: Saved,
    save: u64,
    on_disk: u64,
    retry_at: Option<AktorInstant>,
    /// Dropping the sender ends that connection.
    here: BTreeMap<String, UnboundedSender<String>>,
    answers: Vec<Answer>,
    disk: AktorLatestOf<save>,
}

struct Answer {
    to: String,
    says: String,
    /// The save it waits for, `settle` fills that in.
    after: Option<u64>,
}

#[derive(Er)]
struct Banned;

#[aktor]
fn join(lobby: &mut Lobby, name: String, to: UnboundedSender<String>) -> ErResult<(), Banned> {
    if lobby.saved.bans.contains(&name) {
        er_bail!(Banned);
    }

    lobby.here.insert(name, to);
    Ok(())
}

#[aktor]
fn ban(lobby: &mut Lobby, name: String) {
    lobby.saved.bans.insert(name);
}

#[aktor]
fn new_key(lobby: &mut Lobby, name: String) {
    let key = lobby.saved.keys.get(&name).map_or(1, |key| key + 1);
    lobby.saved.keys.insert(name.clone(), key);

    lobby.answers.push(Answer {
        to: name,
        says: format!("your key is {key}"),
        after: None,
    });
}

#[aktor]
fn disk_said(lobby: &mut Lobby, said: ErResult<u64, WriteErr>) {
    match said {
        Ok(save) => lobby.on_disk = save,
        Err(error) => {
            println!("Not saved, trying again: {}", error.er_report());
            lobby.retry_at = Some(AktorInstant::now() + Duration::from_millis(100));
        }
    }
}

/// For whoever runs it.
#[aktor]
fn not_saved(lobby: &Lobby) -> bool {
    lobby.retry_at.is_some()
}

/// Everything that follows from what's true now. It runs after every call.
fn settle(lobby: &mut Lobby) -> AktorNext {
    let bans = &lobby.saved.bans;
    lobby.here.retain(|name, _| !bans.contains(name));

    let retry = lobby.retry_at.is_some_and(|at| at <= AktorInstant::now());
    if lobby.saved != lobby.sent || retry {
        lobby.sent = lobby.saved.clone();
        lobby.save += 1;
        lobby.retry_at = None;
        lobby.disk.send(lobby.save, lobby.saved.clone());
    }

    for answer in &mut lobby.answers {
        answer.after.get_or_insert(lobby.save);
    }
    let on_disk = lobby.on_disk;
    let safe = |answer: &mut Answer| answer.after.is_some_and(|save| save <= on_disk);
    for answer in lobby.answers.extract_if(.., safe) {
        if let Some(to) = lobby.here.get(&answer.to) {
            let _ = to.send(answer.says);
        }
    }

    match lobby.retry_at {
        Some(at) => AktorNext::At(at),
        None => AktorNext::AfterCall,
    }
}

struct Disk {
    file: PathBuf,
    /// The newest one, when the disk refused it.
    unsaved: Option<Saved>,
    said: AktorSlotWriter<ErResult<u64, WriteErr>>,
}

#[aktor]
fn save(disk: &mut Disk, number: u64, newest: Saved) {
    let written = write(&disk.file, &newest);

    disk.unsaved = written.is_err().then_some(newest);
    disk.said.send(written.map(|()| number));
}

#[derive(Er)]
struct WriteErr(&'static str);
fn write(file: &Path, saved: &Saved) -> ErResult<(), WriteErr> {
    let bytes = pakke::encode(saved).er("encode")?;
    let new = file.with_extension("new");

    let mut open = fs::File::create(&new).er("create the new file")?;
    io::Write::write_all(&mut open, &bytes).er("write")?;
    open.sync_all().er("flush")?;

    fs::rename(new, file).er("replace the old file")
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

/// One last try. When the disk still refuses, the report says so.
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
    let (said, mut hears) = aktor_slot();

    let disk = AktorNew {
        name: "disk".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async move || Disk {
            file,
            unsaved: None,
            said,
        }),
        end: close_disk,
    };
    let disk = app.start(disk, ()).await;
    let (disk, _) = save::latest(&disk);

    let lobby = AktorNew {
        name: "lobby".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async move || Lobby {
            sent: saved.clone(),
            saved,
            save: 0,
            on_disk: 0,
            retry_at: None,
            here: BTreeMap::new(),
            answers: Vec::new(),
            disk,
        }),
        end: (),
    }
    .hooks(AktorHooks {
        turn: Some(settle),
        ..AktorHooks::NONE
    });
    let lobby = app.start(lobby, ()).await;

    let tells = lobby.clone();
    aktor_task(
        app,
        AktorTaskSetup {
            name: "what the disk says".into(),
            kind: AktorTaskKind::Tokio(Handle::current()),
            life: AktorLife::UntilDone,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| {
            while let AktorWait::Ready(said) = hears.next().await {
                disk_said(&tells, said).await;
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
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er(())?;

    let (to_katten, mut katten) = unbounded_channel();
    let (to_bingo, mut bingo) = unbounded_channel();
    join(&app, "Katten".into(), to_katten).await.er(())?;
    join(&app, "BingoManden".into(), to_bingo).await.er(())?;

    // The folder isn't there yet, so the disk refuses everything. The lobby goes on without it.
    new_key(&app, "Katten".into()).await;
    ban(&app, "BingoManden".into()).await;
    assert_eq!(bingo.recv().await, None);
    while !not_saved(&app).await {
        sleep(Duration::from_millis(1)).await;
    }
    assert!(katten.try_recv().is_err());

    // Now it works, and Katten hears about the key when it's saved.
    fs::create_dir(&folder).er(())?;
    assert_eq!(katten.recv().await.as_deref(), Some("your key is 1"));
    assert_eq!(read(&file).er(())?.keys["Katten"], 1);

    // Nobody waits for this one, and it's still saved.
    drop(ban(&app, "HaandboldFuglen".into()).push());
    assert!(app.close_now().await.is_ok());
    assert!(read(&file).er(())?.bans.contains("HaandboldFuglen"));

    fs::remove_dir_all(folder).er(())?;
    println!("Everything was saved");
    Ok(())
}

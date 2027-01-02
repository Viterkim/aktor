use super::*;
use crate::udp;
#[cfg(unix)]
use socket2::{Domain, SockAddr, Socket, Type};

pub struct Bound {
    pub listener: Listener,
    pub address: AktorAddress,
    #[cfg(unix)]
    pub socket: Option<SocketPath>,
}

#[derive(Er)]
pub struct BindErr {
    pub address: AktorAddress,
}
pub async fn bind(address: &AktorListenAddress, options: &Limits) -> ErResult<Bound, BindErr> {
    let e = |_| AktorAddress::from(address);

    match address {
        #[cfg(unix)]
        AktorListenAddress::Unix { path, permissions } => unix(path, *permissions).await.er(e),
        AktorListenAddress::Tcp(address) => {
            let listener = TcpListener::bind(address).await.er(e)?;
            let address = AktorAddress::Tcp(listener.local_addr().er(e)?);

            Ok(Bound {
                listener: Listener::Tcp(listener),
                address,
                #[cfg(unix)]
                socket: None,
            })
        }
        AktorListenAddress::Utp(address) => {
            let capacity = options.max_connections.get().saturating_add(1);
            let socket = udp::Socket::bind(*address, capacity).er(e)?;
            let address = AktorAddress::Utp(socket.socket.bind_addr());

            Ok(Bound {
                listener: Listener::Udp(socket),
                address,
                #[cfg(unix)]
                socket: None,
            })
        }
    }
}

#[cfg(unix)]
#[derive(Er)]
pub struct BindUnixErr {
    pub path: PathBuf,
    pub msg: &'static str,
}
#[cfg(unix)]
async fn unix(path: &Path, permissions: u32) -> ErResult<Bound, BindUnixErr> {
    let e = |msg| (path, msg);
    let mut lock_path = path.as_os_str().to_owned();

    lock_path.push(".lock");

    // Never delete the lock file on shutdown, or two listeners can end up locking different inodes.
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(permissions)
        .open(lock_path)
        .er(e("open the lock file"))?;

    match lock.try_lock() {
        Ok(()) => {}
        Err(owned @ TryLockError::WouldBlock) => {
            let in_use = std::io::Error::from(std::io::ErrorKind::AddrInUse);
            er_bail!(e("socket lock is already held"), [owned, in_use]);
        }
        Err(TryLockError::Error(error)) => er_bail!(e("acquire the socket lock"), error),
    }
    lock.set_permissions(std::fs::Permissions::from_mode(permissions))
        .er(e("set lock file permissions"))?;

    let address = SockAddr::unix(path).er(e("socket address"))?;
    let listener = Socket::new(Domain::UNIX, Type::STREAM, None).er(e("create socket"))?;

    match listener.bind(&address) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            let probe = timeout(Duration::from_millis(100), UnixStream::connect(path)).await;
            let socket = std::fs::symlink_metadata(path)
                .er(e("check the file type at the socket path"))?
                .file_type()
                .is_socket();

            if !socket {
                er_bail!(e("existing file at the bind path is not a socket"), error);
            }

            match probe {
                Ok(Err(refused)) if refused.kind() == std::io::ErrorKind::ConnectionRefused => {}
                Ok(Ok(_)) => er_bail!(e("socket is in use"), error),
                Ok(Err(other)) => er_bail!(e("can't tell if the socket is in use"), other),
                Err(slow) => er_bail!(e("socket connection probe timed out"), [error, slow]),
            }

            std::fs::remove_file(path).er(e("remove the stale socket"))?;
            listener.bind(&address).er(e("bind"))?;
        }
        Err(error) => er_bail!(e("bind"), error),
    }

    let metadata = std::fs::symlink_metadata(path).er(e("read socket metadata"))?;
    let mut socket = SocketPath {
        path: Some(path.into()),
        device: metadata.dev(),
        inode: metadata.ino(),
        _lock: lock,
    };

    let listener = match listen(listener, path, permissions) {
        Ok(listener) => listener,
        Err(error) => er_bail!(error, [socket.remove()]),
    };

    Ok(Bound {
        listener: Listener::Unix(listener),
        address: AktorAddress::Unix(path.to_owned()),
        socket: Some(socket),
    })
}

#[cfg(unix)]
fn listen(listener: Socket, path: &Path, permissions: u32) -> ErResult<UnixListener, BindUnixErr> {
    let e = |msg| (path, msg);

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(permissions))
        .er(e("set socket permissions"))?;
    listener
        .set_nonblocking(true)
        .er(e("set the socket to nonblocking mode"))?;
    listener.listen(1024).er(e("listen"))?;

    UnixListener::from_std(listener.into()).er(e("register the Unix listener with Tokio"))
}

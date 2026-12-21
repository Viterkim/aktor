use super::*;
use socket2::{Domain, SockAddr, Socket, Type};

pub struct Bound {
    pub listener: Listener,
    pub address: Address,
    pub socket: Option<SocketPath>,
}

#[derive(Er)]
pub struct BindErr {
    pub address: ListenAddress,
}
pub async fn bind(address: &ListenAddress, options: &Limits) -> ErResult<Bound, BindErr> {
    #[cfg(not(feature = "udp"))]
    let _ = options;

    let e = |_| address.clone();

    match address {
        Address::Unix(config) => unix(&config.path, config.permissions).await.er(e),
        Address::Tcp(address) => {
            let listener = TcpListener::bind(address).await.er(e)?;
            let address = Address::Tcp(listener.local_addr().er(e)?);

            Ok(Bound {
                listener: Listener::Tcp(listener),
                address,
                socket: None,
            })
        }
        #[cfg(feature = "udp")]
        Address::Udp(address) => {
            let socket =
                crate::udp::Socket::bind(*address, options.max_connections.get().saturating_add(1))
                    .await
                    .er(e)?;
            let address = Address::Udp(socket.socket.bind_addr());

            Ok(Bound {
                listener: Listener::Udp(socket),
                address,
                socket: None,
            })
        }
    }
}

#[derive(Er)]
pub struct BindUnixErr {
    pub path: PathBuf,
    pub msg: &'static str,
}
async fn unix(path: &Path, permissions: u32) -> ErResult<Bound, BindUnixErr> {
    let e = |msg| (path, msg);
    let mut lock_path = path.as_os_str().to_owned();

    lock_path.push(".lock");

    // If we delete the file on shutdown, two listeners can end up locking different inodes.
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(permissions)
        .open(lock_path)
        .er(e("open the lock file"))?;

    lock.try_lock().er(e("socket is already owned"))?;
    lock.set_permissions(std::fs::Permissions::from_mode(permissions))
        .er(e("set lock file permissions"))?;

    let address = SockAddr::unix(path).er(e("socket address"))?;
    let listener = Socket::new(Domain::UNIX, Type::STREAM, None).er(e("create socket"))?;

    match listener.bind(&address) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            let stale = matches!(
                timeout(Duration::from_millis(100), UnixStream::connect(path)).await,
                Ok(Err(ref error)) if error.kind() == std::io::ErrorKind::ConnectionRefused
            );
            let socket = std::fs::symlink_metadata(path)
                .er(e("check the old socket"))?
                .file_type()
                .is_socket();

            if !stale || !socket {
                er_bail!(e("socket is in use"), error);
            }

            std::fs::remove_file(path).er(e("remove the stale socket"))?;
            listener.bind(&address).er(e("bind"))?;
        }
        Err(error) => er_bail!(e("bind"), error),
    }

    let metadata = std::fs::symlink_metadata(path).er(e("read the socket"))?;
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
        address: Address::Unix(path.to_owned()),
        socket: Some(socket),
    })
}

fn listen(listener: Socket, path: &Path, permissions: u32) -> ErResult<UnixListener, BindUnixErr> {
    let e = |msg| (path, msg);

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(permissions))
        .er(e("set socket permissions"))?;
    listener
        .set_nonblocking(true)
        .er(e("make it nonblocking"))?;
    listener.listen(1024).er(e("listen"))?;

    UnixListener::from_std(listener.into()).er(e("hand it to tokio"))
}

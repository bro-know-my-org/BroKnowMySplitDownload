use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use std::os::unix::ffi::OsStrExt;
use tokio::net::{UnixListener, UnixStream};

pub struct Endpoint {
    path: PathBuf,
    temporary: bool,
}

impl Endpoint {
    pub fn new(root: &Path, id: &str) -> Self {
        let path = root.join(format!("{id}.sock"));
        if SocketAddr::from_pathname(&path).is_ok() {
            Self {
                path,
                temporary: false,
            }
        } else {
            // sockaddr_un is limited to 104 bytes on macOS. Keep the same
            // derived name in a short, private directory for deep state roots.
            let hash = format!("{:x}", Sha256::digest(root.as_os_str().as_bytes()));
            let path = Path::new("/tmp")
                .join(format!("bkmsd-{}-{id}", &hash[..16]))
                .join("stats.sock");
            Self {
                path,
                temporary: true,
            }
        }
    }

    pub fn listen(&self) -> io::Result<Listener> {
        if self.temporary {
            let tmp = fs::metadata("/tmp")?;
            if !tmp.is_dir() || tmp.uid() != 0 || tmp.mode() & 0o1000 == 0 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            fs::DirBuilder::new().mode(0o700).create(self.directory())?;
        }
        match UnixListener::bind(&self.path) {
            Ok(listener) => Ok(Listener(listener)),
            Err(error) => {
                if self.temporary {
                    let _ = self.remove();
                }
                Err(error)
            }
        }
    }

    pub async fn connect(&self) -> io::Result<UnixStream> {
        if self.temporary {
            let meta = tokio::fs::symlink_metadata(self.directory()).await?;
            check_directory_meta(&meta)?;
        }
        let meta = tokio::fs::symlink_metadata(&self.path).await?;
        check_socket_meta(&meta)?;
        let stream = UnixStream::connect(&self.path).await?;
        check_peer(&stream)?;
        Ok(stream)
    }

    pub fn remove(&self) -> io::Result<()> {
        if self.temporary {
            match fs::symlink_metadata(self.directory()) {
                Ok(meta) => check_directory_meta(&meta)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            }
        }
        match fs::symlink_metadata(&self.path) {
            Ok(meta) => {
                check_socket_meta(&meta)?;
                ignore_missing(fs::remove_file(&self.path))?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if self.temporary {
            ignore_missing(fs::remove_dir(self.directory()))?;
        }
        Ok(())
    }

    fn directory(&self) -> &Path {
        self.path.parent().unwrap()
    }
}

fn ignore_missing(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn check_directory_meta(meta: &fs::Metadata) -> io::Result<()> {
    if meta.is_dir() && meta.uid() == current_uid() && meta.mode() & 0o077 == 0 {
        Ok(())
    } else {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

fn check_socket_meta(meta: &fs::Metadata) -> io::Result<()> {
    if meta.file_type().is_socket() && meta.uid() == current_uid() {
        Ok(())
    } else {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

pub struct Listener(UnixListener);

impl Listener {
    pub async fn accept(&mut self) -> io::Result<Option<UnixStream>> {
        match self.0.accept().await {
            Ok((stream, _)) => Ok(check_peer(&stream).is_ok().then_some(stream)),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

fn current_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn check_peer(stream: &UnixStream) -> io::Result<()> {
    if stream.peer_cred()?.uid() == current_uid() {
        Ok(())
    } else {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

use super::config::Settings;
use anyhow::{Context, Result, ensure};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

#[cfg(windows)]
#[path = "paths_windows.rs"]
mod platform;

pub fn root(settings: &Settings) -> Result<PathBuf> {
    if let Some(path) = &settings.directory {
        return Ok(std::path::absolute(path)?);
    }
    if let Some(path) = env::var_os("BKMSD_STATS_DIR").map(PathBuf::from) {
        ensure!(
            path.is_absolute(),
            "BKMSD_STATS_DIR requires an absolute path"
        );
        return Ok(path);
    }
    let base = match env::consts::OS {
        "windows" => env::var_os("LOCALAPPDATA").map(PathBuf::from),
        "macos" => env::home_dir().map(|path| path.join("Library/Application Support")),
        _ => env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .or_else(|| env::home_dir().map(|path| path.join(".local/share"))),
    };
    Ok(base
        .filter(|path| path.is_absolute())
        .context("missing user data directory")?
        .join("bkmsd/stats"))
}

pub const DATABASE: &str = "traffic.sqlite3";

pub fn prepare_dir(root: &Path, create: bool) -> Result<bool> {
    match root.symlink_metadata() {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !create => return Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = root
                .parent()
                .context("missing statistics directory parent")?;
            fs::create_dir_all(parent)?;
            match platform::create(root) {
                Ok(()) => {}
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::AlreadyExists) => {
                }
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error.into()),
    }
    platform::check(root, true)?;
    Ok(true)
}

pub fn prepare(root: &Path, create: bool) -> Result<bool> {
    if !prepare_dir(root, create)? {
        return Ok(false);
    }
    for name in [
        DATABASE,
        "traffic.sqlite3-wal",
        "traffic.sqlite3-shm",
        "traffic.sqlite3-journal",
    ] {
        let path = root.join(name);
        match platform::check(&path, false) {
            Ok(()) => {}
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

pub fn create_database_file(root: &Path) -> Result<()> {
    let path = root.join(DATABASE);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    match options.open(&path) {
        Ok(_) => platform::check(&path, false),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            platform::check(&path, false)
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(unix)]
mod platform {
    use super::*;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};

    pub fn create(path: &Path) -> Result<()> {
        fs::DirBuilder::new().mode(0o700).create(path)?;
        Ok(())
    }

    pub fn check(path: &Path, directory: bool) -> Result<()> {
        let meta = path.symlink_metadata()?;
        ensure!(
            if directory {
                meta.is_dir()
            } else {
                meta.is_file()
            },
            "statistics path must be a regular file or directory"
        );
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0,
            "statistics directory and files must be private to the current user"
        );
        Ok(())
    }
}

#[cfg(all(unix, test))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn private_files_and_directories_only() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("stats");
        assert!(!prepare(&root, false).unwrap());
        assert!(prepare(&root, true).unwrap());
        create_database_file(&root).unwrap();
        assert!(prepare(&root, false).unwrap());
        let db = root.join(DATABASE);
        fs::remove_file(&db).unwrap();
        symlink(&root, db).unwrap();
        assert!(prepare(&root, false).is_err());
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(prepare_dir(&root, true).is_err());
    }
}

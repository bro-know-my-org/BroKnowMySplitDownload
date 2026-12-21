use super::config::Settings;
use crate::i18n::I18n;
use anyhow::{Context, Result, ensure};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

#[cfg(windows)]
#[path = "paths_windows.rs"]
mod platform;

pub(crate) fn root(settings: &Settings, i18n: I18n) -> Result<PathBuf> {
    if let Some(path) = &settings.directory {
        return Ok(std::path::absolute(path)?);
    }
    if let Some(path) = env::var_os("BKMSD_STATS_DIR").map(PathBuf::from) {
        ensure!(
            path.is_absolute(),
            i18n.text("cli.stats.path.absolute_required")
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
        .context(i18n.text("cli.stats.path.user_data_missing"))?
        .join("bkmsd/stats"))
}

pub const DATABASE: &str = "traffic.sqlite3";

pub(crate) fn prepare_dir(root: &Path, create: bool, i18n: I18n) -> Result<bool> {
    match root.symlink_metadata() {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !create => return Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = root
                .parent()
                .context(i18n.text("cli.stats.path.parent_missing"))?;
            fs::create_dir_all(parent)?;
            match platform::create(root, i18n) {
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
    platform::check(root, true, i18n)?;
    Ok(true)
}

pub(crate) fn prepare(root: &Path, create: bool, i18n: I18n) -> Result<bool> {
    if !prepare_dir(root, create, i18n)? {
        return Ok(false);
    }
    for name in [
        DATABASE,
        "traffic.sqlite3-wal",
        "traffic.sqlite3-shm",
        "traffic.sqlite3-journal",
    ] {
        let path = root.join(name);
        match platform::check(&path, false, i18n) {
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
        Ok(_) => platform::check(&path, false, I18n::default()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            platform::check(&path, false, I18n::default())
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(unix)]
mod platform {
    use super::*;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};

    pub fn create(path: &Path, _i18n: I18n) -> Result<()> {
        fs::DirBuilder::new().mode(0o700).create(path)?;
        Ok(())
    }

    pub fn check(path: &Path, directory: bool, i18n: I18n) -> Result<()> {
        let meta = path.symlink_metadata()?;
        ensure!(
            if directory {
                meta.is_dir()
            } else {
                meta.is_file()
            },
            i18n.text("cli.stats.path.regular_required")
        );
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0,
            i18n.text("cli.stats.path.private_required")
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
        assert!(!prepare(&root, false, I18n::default()).unwrap());
        assert!(prepare(&root, true, I18n::default()).unwrap());
        create_database_file(&root).unwrap();
        assert!(prepare(&root, false, I18n::default()).unwrap());
        let db = root.join(DATABASE);
        fs::remove_file(&db).unwrap();
        symlink(&root, db).unwrap();
        assert!(prepare(&root, false, I18n::default()).is_err());
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(prepare_dir(&root, true, I18n::default()).is_err());
    }
}

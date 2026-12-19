use super::ca::{LocalCa, entry_exists};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
};
use tokio_rustls::rustls::pki_types::{CertificateDer, pem::PemObject};

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum Action {
    Install,
    Remove,
}

pub(crate) fn directory() -> Result<PathBuf> {
    let base = match env::consts::OS {
        "windows" => env::var_os("LOCALAPPDATA").map(PathBuf::from),
        "macos" => env::home_dir().map(|p| p.join("Library/Application Support")),
        _ => env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .or_else(|| env::home_dir().map(|p| p.join(".local/share"))),
    };
    Ok(base
        .filter(|p| p.is_absolute())
        .context("missing user data directory")?
        .join("bkmsd/ca"))
}

pub(super) fn interactive() -> bool {
    #[cfg(unix)]
    if rustix::termios::tcgetpgrp(io::stdin()) != Ok(rustix::process::getpgrp()) {
        return false;
    }
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

fn remember(dir: &Path, state: &str) -> Result<()> {
    #[cfg(unix)]
    let directory = fs::File::open(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    #[cfg(unix)]
    super::ca::owner_only(tmp.as_file())?;
    tmp.write_all(state.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(dir.join("trust-state"))?;
    #[cfg(unix)]
    directory.sync_all()?;
    Ok(())
}

fn fingerprint(cert: &CertificateDer<'_>) -> String {
    format!("{:x}", Sha256::digest(cert.as_ref()))
}

fn read_state(path: &Path) -> Result<Option<String>> {
    if !entry_exists(path)? {
        return Ok(None);
    }
    ensure!(
        path.symlink_metadata()?.is_file(),
        "expected regular trust state"
    );
    Ok(Some(fs::read_to_string(path)?))
}

fn read_cert(path: &Path) -> Result<CertificateDer<'static>> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        "expected regular CA certificate"
    );
    Ok(CertificateDer::from_pem_file(path)?)
}

pub(crate) fn trusted(cert: &CertificateDer<'_>) -> Result<bool> {
    let roots = rustls_native_certs::load_native_certs();
    let found = roots.certs.contains(cert);
    ensure!(
        found || roots.errors.is_empty(),
        "cannot read native CA bundle: {:?}",
        roots.errors
    );
    Ok(found)
}

fn lock_state(dir: &Path, exclusive: bool) -> Result<fs::File> {
    let path = dir.join("trust.lock");
    let exists = entry_exists(&path)?;
    if exists {
        ensure!(
            path.symlink_metadata()?.is_file(),
            "expected regular trust lock"
        );
    }
    let lock = fs::File::options()
        .read(true)
        .write(exclusive || !exists)
        .create(!exists)
        .truncate(false)
        .open(path)?;
    #[cfg(unix)]
    if !exists {
        super::ca::owner_only(&lock)?;
    }
    if exclusive {
        lock.try_lock()
    } else {
        lock.try_lock_shared()
    }
    .context("another CA operation is running")?;
    Ok(lock)
}

pub(super) fn needs_prompt() -> bool {
    interactive()
        && directory().is_ok_and(|dir| matches!(read_state(&dir.join("trust-state")), Ok(None)))
}

pub(super) async fn automatic(prompt: bool) -> Result<Option<LocalCa>> {
    let dir = directory()?;
    let state = dir.join("trust-state");
    if let Some(saved) = read_state(&state)? {
        ensure!(
            !saved.starts_with("pending-"),
            "pending CA change; retry bkmsd ca install or bkmsd ca remove"
        );
        if saved == "off" {
            return Ok(None);
        }
        let ca = LocalCa::load(&dir, true)
            .await?
            .context("saved CA missing")?;
        let _lock = lock_state(&dir, false)?;
        ensure!(
            read_state(&state)?.as_ref() == Some(&saved),
            "trust state changed during startup"
        );
        let cert = CertificateDer::from(ca.der());
        ensure!(
            saved == fingerprint(&cert) && trusted(&cert)?,
            "saved CA changed or no longer trusted"
        );
        return Ok(Some(ca));
    }
    if !prompt || !interactive() {
        return Ok(None);
    }
    configure(&dir, true).await
}

pub async fn manage(action: Action) -> Result<()> {
    ensure!(
        interactive(),
        "CA management requires an interactive terminal"
    );
    configure(&directory()?, matches!(action, Action::Install)).await?;
    Ok(())
}

async fn configure(dir: &Path, install: bool) -> Result<Option<LocalCa>> {
    let state = dir.join("trust-state");
    let saved = read_state(&state)?.unwrap_or_default();
    let recorded = saved
        .strip_prefix("pending-install:")
        .or_else(|| saved.strip_prefix("pending-remove:"))
        .unwrap_or(&saved);
    let managed = !recorded.is_empty() && recorded != "off";
    ensure!(
        install || managed,
        "no recorded BKMSD installation to remove"
    );
    let path = dir.join("ca.pem");
    if managed {
        let original = read_cert(&path)
            .with_context(|| format!("restore CA {recorded} before changing trust"))?;
        ensure!(
            fingerprint(&original) == recorded,
            "CA changed; restore CA {recorded} before changing trust"
        );
    }
    let ca = if install {
        LocalCa::load(dir, false).await?
    } else {
        None
    };
    let cert = match &ca {
        Some(ca) => CertificateDer::from(ca.der()),
        None => read_cert(&path)?,
    };
    let id = fingerprint(&cert);
    ensure!(!managed || id == recorded, "CA changed during setup");
    let scope = if cfg!(target_os = "linux") {
        "system-wide (administrator access)"
    } else {
        "current user"
    };
    #[cfg(target_os = "linux")]
    if linux_store().is_none() {
        anyhow::bail!(
            "unsupported trust store; manage {} manually and use forward --ca-dir {}",
            path.display(),
            dir.display()
        );
    }
    eprintln!("BKMSD CA {}\nSHA-256 {id}", path.display());
    if install {
        eprintln!(
            "Trust this root {scope}? It can sign for any site. BKMSD can read HTTPS traffic sent through this proxy, including credentials."
        );
    } else {
        eprintln!("Remove BKMSD root trust ({scope}) and disable automatic HTTPS processing?");
    }
    eprint!("Type yes to confirm [default no] ");
    io::stderr().flush()?;
    // A blocked terminal read must not prevent Ctrl+C or runtime shutdown.
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().spawn(move || {
        let mut answer = String::new();
        let result = io::stdin().read_line(&mut answer).map(|_| answer);
        let _ = send.send(result);
    })?;
    let answer = receive.await??;
    ensure!(!answer.is_empty(), "confirmation interrupted");
    let _lock = lock_state(dir, true)?;
    ensure!(
        read_state(&state)?.unwrap_or_default() == saved,
        "trust state changed; retry"
    );
    ensure!(
        fingerprint(&read_cert(&path)?) == id,
        "CA changed during confirmation"
    );
    if !answer.trim().eq_ignore_ascii_case("yes") {
        if install && saved.is_empty() {
            remember(dir, "off")?;
        }
        eprintln!("Cancelled.");
        return Ok(None);
    }
    // Pass only the single public certificate displayed above to system tools.
    let mut public = tempfile::Builder::new().suffix(".pem").tempfile_in(dir)?;
    #[cfg(unix)]
    super::ca::owner_only(public.as_file())?;
    public.write_all(pem::encode(&pem::Pem::new("CERTIFICATE", cert.as_ref())).as_bytes())?;
    let public = public.into_temp_path();
    ensure!(
        env::var_os("SSL_CERT_FILE").is_none() && env::var_os("SSL_CERT_DIR").is_none(),
        "unset SSL_CERT_FILE and SSL_CERT_DIR to verify the system trust store"
    );
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;
        for program in [
            "/usr/bin/sudo",
            "/usr/bin/install",
            "/usr/bin/mv",
            "/usr/bin/rm",
            linux_store().context("unsupported trust store")?.1,
        ] {
            let meta = fs::metadata(program).with_context(|| format!("missing {program}"))?;
            ensure!(
                meta.is_file() && meta.permissions().mode() & 0o111 != 0,
                "cannot execute {program}"
            );
        }
    }
    let action = if install { "install" } else { "remove" };
    remember(dir, &format!("pending-{action}:{id}"))?;
    #[cfg(target_os = "linux")]
    linux_change(&public, &id, install)
        .await
        .context("pending CA change; retry install or remove")?;
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    super::desktop::change(&public, install)
        .await
        .context("pending CA change; retry install or remove")?;
    let roots = rustls_native_certs::load_native_certs();
    let complete = roots.errors.is_empty() && !roots.certs.is_empty();
    #[cfg(target_os = "linux")]
    let complete = if !install
        && !complete
        && linux_store().is_some_and(|(_, tool)| tool.ends_with("/update-ca-certificates"))
    {
        // A broken unrelated hash link can coexist with a complete Debian bundle.
        let bundle = CertificateDer::pem_file_iter("/etc/ssl/certs/ca-certificates.crt")?
            .collect::<Result<Vec<_>, _>>()?;
        !bundle.is_empty()
            && !bundle.contains(&cert)
            && !entry_exists(
                &Path::new("/usr/local/share/ca-certificates").join(format!("bkmsd-{id}.crt")),
            )?
    } else {
        complete
    };
    ensure!(
        roots.certs.contains(&cert) == install && (install || complete),
        "pending CA change; cannot verify system trust, inspect the certificate store before retrying. Native load errors: {:?}",
        roots.errors
    );
    remember(dir, if install { &id } else { "off" })?;
    eprintln!("BKMSD CA trust change verified.");
    Ok(ca)
}

#[cfg(target_os = "linux")]
fn linux_store() -> Option<(&'static str, &'static str)> {
    [
        (
            "/usr/local/share/ca-certificates",
            "/usr/sbin/update-ca-certificates",
        ),
        (
            "/etc/pki/ca-trust/source/anchors",
            "/usr/bin/update-ca-trust",
        ),
        (
            "/etc/ca-certificates/trust-source/anchors",
            "/usr/bin/update-ca-trust",
        ),
    ]
    .into_iter()
    .find(|(dir, tool)| Path::new(dir).is_dir() && Path::new(tool).is_file())
}

#[cfg(target_os = "linux")]
async fn linux_change(public: &Path, id: &str, install: bool) -> Result<()> {
    use tokio::process::Command;
    let (anchors, refresh) = linux_store().context("unsupported Linux trust store")?;
    let target = Path::new(anchors).join(format!("bkmsd-{id}.crt"));
    async fn run(cmd: &mut Command) -> Result<()> {
        ensure!(
            cmd.kill_on_drop(true).status().await?.success(),
            "system trust command failed"
        );
        Ok(())
    }
    let exists = entry_exists(&target)?;
    if exists {
        ensure!(
            fingerprint(&read_cert(&target)?) == id,
            "installed CA changed"
        );
    }
    if install && !exists {
        let staged = Path::new(anchors).join(format!(".bkmsd-{id}.tmp"));
        run(Command::new("/usr/bin/sudo")
            .args(["/usr/bin/install", "-m", "0644", "--", "/dev/stdin"])
            .arg(&staged)
            .stdin(fs::File::open(public)?))
        .await?;
        ensure!(fingerprint(&read_cert(&staged)?) == id, "staged CA changed");
        run(Command::new("/usr/bin/sudo")
            .args(["/usr/bin/mv", "-T", "--"])
            .arg(staged)
            .arg(&target))
        .await?;
    } else if !install && exists {
        run(Command::new("/usr/bin/sudo")
            .args(["/usr/bin/rm", "--"])
            .arg(&target))
        .await?;
    }
    let mut update = Command::new("/usr/bin/sudo");
    update.arg(refresh);
    if !install && refresh.ends_with("/update-ca-certificates") {
        update.arg("--fresh");
    }
    run(&mut update).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replacement_pair_cannot_overwrite_installed_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("current");
        let first = LocalCa::open(&tmp.path().join("original"), false)
            .unwrap()
            .unwrap();
        let id = fingerprint(&CertificateDer::from(first.der()));
        LocalCa::open(&dir, false).unwrap();
        remember(&dir, &id).unwrap();
        for install in [false, true] {
            assert!(configure(&dir, install).await.is_err());
            assert_eq!(fs::read_to_string(dir.join("trust-state")).unwrap(), id);
        }
    }
}

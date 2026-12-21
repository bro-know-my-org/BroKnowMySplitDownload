use super::ca::{LocalCa, entry_exists};
use crate::i18n::I18n;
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
    localized_directory(I18n::default())
}

fn localized_directory(i18n: I18n) -> Result<PathBuf> {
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
        .context(i18n.text("cli.ca.error.user_data_dir"))?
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

fn read_state(path: &Path, i18n: I18n) -> Result<Option<String>> {
    if !entry_exists(path)? {
        return Ok(None);
    }
    ensure!(
        path.symlink_metadata()?.is_file(),
        i18n.text("cli.ca.error.state_not_file")
    );
    Ok(Some(fs::read_to_string(path)?))
}

fn read_cert(path: &Path, i18n: I18n) -> Result<CertificateDer<'static>> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        i18n.text("cli.ca.error.cert_not_file")
    );
    Ok(CertificateDer::from_pem_file(path)?)
}

pub(crate) fn trusted(cert: &CertificateDer<'_>) -> Result<bool> {
    localized_trusted(cert, I18n::default())
}

fn localized_trusted(cert: &CertificateDer<'_>, i18n: I18n) -> Result<bool> {
    let roots = rustls_native_certs::load_native_certs();
    let found = roots.certs.contains(cert);
    ensure!(
        found || roots.errors.is_empty(),
        i18n.format(
            "cli.ca.error.read_native_bundle",
            &[("errors", &format_args!("{:?}", roots.errors))]
        )
    );
    Ok(found)
}

fn lock_state(dir: &Path, exclusive: bool, i18n: I18n) -> Result<fs::File> {
    let path = dir.join("trust.lock");
    let exists = entry_exists(&path)?;
    if exists {
        ensure!(
            path.symlink_metadata()?.is_file(),
            i18n.text("cli.ca.error.lock_not_file")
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
    .context(i18n.text("cli.ca.error.locked"))?;
    Ok(lock)
}

pub(super) fn needs_prompt(i18n: I18n) -> bool {
    interactive()
        && localized_directory(i18n)
            .is_ok_and(|dir| matches!(read_state(&dir.join("trust-state"), i18n), Ok(None)))
}

pub(super) async fn automatic(prompt: bool, i18n: I18n) -> Result<Option<LocalCa>> {
    let dir = localized_directory(i18n)?;
    let state = dir.join("trust-state");
    if let Some(saved) = read_state(&state, i18n)? {
        ensure!(
            !saved.starts_with("pending-"),
            i18n.text("cli.ca.error.pending_startup")
        );
        if saved == "off" {
            return Ok(None);
        }
        let ca = LocalCa::load(&dir, true)
            .await
            .context(i18n.text("cli.ca.error.load"))?
            .context(i18n.text("cli.ca.error.saved_missing"))?;
        let _lock = lock_state(&dir, false, i18n)?;
        ensure!(
            read_state(&state, i18n)?.as_ref() == Some(&saved),
            i18n.text("cli.ca.error.state_changed_startup")
        );
        let cert = CertificateDer::from(ca.der());
        ensure!(
            saved == fingerprint(&cert) && localized_trusted(&cert, i18n)?,
            i18n.text("cli.ca.error.saved_untrusted")
        );
        return Ok(Some(ca));
    }
    if !prompt || !interactive() {
        return Ok(None);
    }
    configure(&dir, true, i18n).await
}

pub async fn manage(action: Action, i18n: I18n) -> Result<()> {
    ensure!(interactive(), i18n.text("cli.ca.error.requires_terminal"));
    configure(
        &localized_directory(i18n)?,
        matches!(action, Action::Install),
        i18n,
    )
    .await?;
    Ok(())
}

async fn configure(dir: &Path, install: bool, i18n: I18n) -> Result<Option<LocalCa>> {
    let state = dir.join("trust-state");
    let saved = read_state(&state, i18n)?.unwrap_or_default();
    let recorded = saved
        .strip_prefix("pending-install:")
        .or_else(|| saved.strip_prefix("pending-remove:"))
        .unwrap_or(&saved);
    let managed = !recorded.is_empty() && recorded != "off";
    ensure!(
        install || managed,
        i18n.text("cli.ca.error.no_installation")
    );
    let path = dir.join("ca.pem");
    if managed {
        let original = read_cert(&path, i18n).with_context(|| {
            i18n.format("cli.ca.error.restore_certificate", &[("id", &recorded)])
        })?;
        ensure!(
            fingerprint(&original) == recorded,
            i18n.format(
                "cli.ca.error.recorded_certificate_changed",
                &[("id", &recorded)]
            )
        );
    }
    let ca = if install {
        LocalCa::load(dir, false)
            .await
            .context(i18n.text("cli.ca.error.load"))?
    } else {
        None
    };
    let cert = match &ca {
        Some(ca) => CertificateDer::from(ca.der()),
        None => read_cert(&path, i18n)?,
    };
    let id = fingerprint(&cert);
    ensure!(
        !managed || id == recorded,
        i18n.text("cli.ca.error.certificate_changed_setup")
    );
    let scope = if cfg!(target_os = "linux") {
        i18n.text("cli.ca.scope.system")
    } else {
        i18n.text("cli.ca.scope.user")
    };
    #[cfg(target_os = "linux")]
    if linux_store().is_none() {
        anyhow::bail!(i18n.format(
            "cli.ca.error.unsupported_store_manual",
            &[("path", &path.display()), ("directory", &dir.display())],
        ));
    }
    eprintln!(
        "{}",
        i18n.format(
            "cli.ca.confirm.identity",
            &[("path", &path.display()), ("id", &id)]
        )
    );
    let confirm = if install {
        "cli.ca.confirm.install"
    } else {
        "cli.ca.confirm.remove"
    };
    eprintln!("{}", i18n.format(confirm, &[("scope", &scope)]));
    eprint!("{}", i18n.text("cli.ca.confirm.answer"));
    io::stderr().flush()?;
    // A blocked terminal read must not prevent Ctrl+C or runtime shutdown.
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().spawn(move || {
        let mut answer = String::new();
        let result = io::stdin().read_line(&mut answer).map(|_| answer);
        let _ = send.send(result);
    })?;
    let answer = receive.await??;
    ensure!(
        !answer.is_empty(),
        i18n.text("cli.ca.error.confirmation_interrupted")
    );
    let _lock = lock_state(dir, true, i18n)?;
    ensure!(
        read_state(&state, i18n)?.unwrap_or_default() == saved,
        i18n.text("cli.ca.error.state_changed_confirmation")
    );
    ensure!(
        fingerprint(&read_cert(&path, i18n)?) == id,
        i18n.text("cli.ca.error.certificate_changed_confirmation")
    );
    if !answer.trim().eq_ignore_ascii_case("yes") {
        if install && saved.is_empty() {
            remember(dir, "off")?;
        }
        eprintln!("{}", i18n.text("cli.ca.cancelled"));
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
        i18n.text("cli.ca.error.cert_env")
    );
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;
        for program in [
            "/usr/bin/sudo",
            "/usr/bin/install",
            "/usr/bin/mv",
            "/usr/bin/rm",
            linux_store()
                .context(i18n.text("cli.ca.error.unsupported_store"))?
                .1,
        ] {
            let meta = fs::metadata(program).with_context(|| {
                i18n.format("cli.ca.error.program_missing", &[("program", &program)])
            })?;
            ensure!(
                meta.is_file() && meta.permissions().mode() & 0o111 != 0,
                i18n.format(
                    "cli.ca.error.program_not_executable",
                    &[("program", &program)]
                )
            );
        }
    }
    let action = if install { "install" } else { "remove" };
    remember(dir, &format!("pending-{action}:{id}"))?;
    #[cfg(target_os = "linux")]
    linux_change(&public, &id, install, i18n)
        .await
        .context(i18n.text("cli.ca.error.pending_change"))?;
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    super::desktop::change(&public, install, i18n)
        .await
        .context(i18n.text("cli.ca.error.pending_change"))?;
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
        i18n.format(
            "cli.ca.error.verify_store",
            &[("errors", &format_args!("{:?}", roots.errors))]
        )
    );
    remember(dir, if install { &id } else { "off" })?;
    eprintln!("{}", i18n.text("cli.ca.verified"));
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
async fn linux_change(public: &Path, id: &str, install: bool, i18n: I18n) -> Result<()> {
    use tokio::process::Command;
    let (anchors, refresh) =
        linux_store().context(i18n.text("cli.ca.error.unsupported_linux_store"))?;
    let target = Path::new(anchors).join(format!("bkmsd-{id}.crt"));
    async fn run(cmd: &mut Command, i18n: I18n) -> Result<()> {
        ensure!(
            cmd.kill_on_drop(true).status().await?.success(),
            i18n.text("cli.ca.error.trust_command")
        );
        Ok(())
    }
    let exists = entry_exists(&target)?;
    if exists {
        ensure!(
            fingerprint(&read_cert(&target, i18n)?) == id,
            i18n.text("cli.ca.error.installed_certificate_changed")
        );
    }
    if install && !exists {
        let staged = Path::new(anchors).join(format!(".bkmsd-{id}.tmp"));
        run(
            Command::new("/usr/bin/sudo")
                .args(["/usr/bin/install", "-m", "0644", "--", "/dev/stdin"])
                .arg(&staged)
                .stdin(fs::File::open(public)?),
            i18n,
        )
        .await?;
        ensure!(
            fingerprint(&read_cert(&staged, i18n)?) == id,
            i18n.text("cli.ca.error.staged_certificate_changed")
        );
        run(
            Command::new("/usr/bin/sudo")
                .args(["/usr/bin/mv", "-T", "--"])
                .arg(staged)
                .arg(&target),
            i18n,
        )
        .await?;
    } else if !install && exists {
        run(
            Command::new("/usr/bin/sudo")
                .args(["/usr/bin/rm", "--"])
                .arg(&target),
            i18n,
        )
        .await?;
    }
    let mut update = Command::new("/usr/bin/sudo");
    update.arg(refresh);
    if !install && refresh.ends_with("/update-ca-certificates") {
        update.arg("--fresh");
    }
    run(&mut update, i18n).await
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
            assert!(configure(&dir, install, I18n::default()).await.is_err());
            assert_eq!(fs::read_to_string(dir.join("trust-state")).unwrap(), id);
        }
    }
}

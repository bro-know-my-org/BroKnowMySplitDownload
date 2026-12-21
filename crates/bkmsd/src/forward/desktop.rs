use crate::i18n::I18n;
use anyhow::{Context, Result, ensure};
use std::path::Path;
use tokio::process::Command;

#[cfg(target_os = "windows")]
pub(super) async fn change(cert: &Path, install: bool, i18n: I18n) -> Result<()> {
    // Keep the path out of PowerShell source, including paths containing quotes.
    let script = r#"
$ErrorActionPreference = 'Stop'
$pem = [IO.File]::ReadAllText($env:BKMSD_CA_FILE)
$der = [Convert]::FromBase64String(($pem -replace '-----(BEGIN|END) CERTIFICATE-----', ''))
$ca = [Security.Cryptography.X509Certificates.X509Certificate2]::new($der)
$store = [Security.Cryptography.X509Certificates.X509Store]::new('Root', 'CurrentUser')
$store.Open('ReadWrite')
try {
    if ($env:BKMSD_CA_ACTION -eq 'install') {
        $store.Add($ca)
    } else {
        foreach ($entry in $store.Certificates) {
            if ($entry.GetRawCertDataString() -ceq $ca.GetRawCertDataString()) {
                $store.Remove($entry)
            }
        }
    }
} finally {
    $store.Close()
}
"#;
    let mut command = Command::new("powershell.exe");
    command
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("BKMSD_CA_FILE", cert)
        .env(
            "BKMSD_CA_ACTION",
            if install { "install" } else { "remove" },
        )
        .kill_on_drop(true);
    let status = tokio::time::timeout(std::time::Duration::from_secs(120), command.status())
        .await
        .context(i18n.text("cli.ca.error.powershell_timeout"))?
        .context(i18n.text("cli.ca.error.powershell_run"))?;
    ensure!(
        status.success(),
        i18n.format("cli.ca.error.powershell_status", &[("status", &status)])
    );
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) async fn change(cert: &Path, install: bool, i18n: I18n) -> Result<()> {
    use sha2::{Digest, Sha256};
    use tokio_rustls::rustls::pki_types::{CertificateDer, pem::PemObject};

    let login = Command::new("/usr/bin/security")
        .args(["login-keychain", "-d", "user"])
        .kill_on_drop(true)
        .output()
        .await
        .context(i18n.text("cli.ca.error.keychain_query"))?;
    ensure!(
        login.status.success(),
        i18n.text("cli.ca.error.keychain_determine")
    );
    let keychain = std::str::from_utf8(&login.stdout)?.trim().trim_matches('"');
    ensure!(
        Path::new(keychain).is_absolute(),
        i18n.text("cli.ca.error.keychain_path")
    );

    let mut command = Command::new("/usr/bin/security");
    if install {
        command
            .args(["add-trusted-cert", "-r", "trustRoot", "-k", keychain])
            .arg(cert);
    } else {
        let der = CertificateDer::from_pem_file(cert)?;
        // A previous attempt may have deleted the certificate before saving state.
        let listing = Command::new("/usr/bin/security")
            .args(["find-certificate", "-a", "-p", keychain])
            .kill_on_drop(true)
            .output()
            .await
            .context(i18n.text("cli.ca.error.keychain_list"))?;
        ensure!(
            listing.status.success(),
            i18n.format(
                "cli.ca.error.keychain_list_status",
                &[("status", &listing.status)]
            )
        );
        let mut present = false;
        for entry in CertificateDer::pem_slice_iter(&listing.stdout) {
            if entry? == der {
                present = true;
                break;
            }
        }
        if !present {
            return Ok(());
        }
        let fingerprint = format!("{:X}", Sha256::digest(der.as_ref()));
        // -t also removes the certificate's user trust settings.
        command.args(["delete-certificate", "-t", "-Z", &fingerprint, keychain]);
    }
    let status = command
        .kill_on_drop(true)
        .status()
        .await
        .context(i18n.text("cli.ca.error.keychain_update"))?;
    ensure!(
        status.success(),
        i18n.format("cli.ca.error.security_status", &[("status", &status)])
    );
    Ok(())
}

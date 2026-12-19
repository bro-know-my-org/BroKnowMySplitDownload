//! Local signing material never goes into the upstream client's trust store.
use crate::tls::Endpoint;
use anyhow::{Context, Result, ensure};
use http::uri::Authority;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use std::{fs, io::Write, path::Path};
use time::{Duration, OffsetDateTime};
use tokio_rustls::rustls::{
    crypto::ring,
    pki_types::{CertificateDer, DnsName, PrivatePkcs8KeyDer, pem::PemObject},
    sign::CertifiedKey,
};

#[cfg(windows)]
mod windows;

pub struct LocalCa {
    endpoints: std::sync::Mutex<std::collections::VecDeque<(OffsetDateTime, Endpoint)>>,
    issuer: Issuer<'static, KeyPair>,
    der: CertificateDer<'static>,
    not_before: OffsetDateTime,
    not_after: OffsetDateTime,
}

pub fn is_dns(host: &str) -> bool {
    DnsName::try_from(host).is_ok() && !host.ends_with('.')
}

#[cfg(unix)]
pub(super) fn owner_only(file: &fs::File) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    Ok(())
}

fn stage(dir: &Path, pem: &str) -> Result<tempfile::NamedTempFile> {
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    #[cfg(unix)]
    owner_only(file.as_file())?;
    private(file.path(), false)?;
    file.write_all(pem.as_bytes())?;
    file.as_file().sync_all()?;
    Ok(file)
}

fn save_pair(dir: &Path, key: &str, cert: &str) -> Result<()> {
    let key = stage(dir, key)?;
    let cert = stage(dir, cert)?;
    let path = dir.join("ca.key");
    key.persist_noclobber(&path)?;
    if let Err(error) = cert.persist_noclobber(dir.join("ca.pem")) {
        fs::remove_file(path)
            .with_context(|| format!("failed to roll back new CA key after {error}"))?;
        return Err(error.into());
    }
    Ok(())
}

pub(super) fn entry_exists(path: &Path) -> std::io::Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn private(path: &Path, directory: bool) -> Result<()> {
    let meta = path.symlink_metadata()?;
    ensure!(
        if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        },
        "expected a regular CA file or directory, without symlinks"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw(),
            "CA directory and key must belong to the effective user"
        );
        ensure!(
            meta.mode() & 0o077 == 0,
            "CA directory and key must be private (chmod 700 directory, 600 key)"
        );
    }
    #[cfg(windows)]
    windows::validate(path)?;
    Ok(())
}

pub(crate) fn can_create(dir: &Path, _subdirectory: bool) -> Result<()> {
    ensure!(dir.is_dir(), "CA parent must be a directory");
    #[cfg(unix)]
    {
        use rustix::fs::{Access, AtFlags, CWD, accessat};
        accessat(
            CWD,
            dir,
            Access::WRITE_OK | Access::EXEC_OK,
            AtFlags::EACCESS,
        )
        .with_context(|| format!("cannot create CA under {}", dir.display()))?;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_ADD_FILE: u32 = 2;
        const FILE_ADD_SUBDIRECTORY: u32 = 4;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x02000000;
        fs::File::options()
            .access_mode(if _subdirectory {
                FILE_ADD_SUBDIRECTORY
            } else {
                FILE_ADD_FILE
            })
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)
            .with_context(|| format!("cannot create CA under {}", dir.display()))?;
    }
    Ok(())
}

impl LocalCa {
    pub async fn load(dir: &Path, check: bool) -> Result<Option<Self>> {
        let dir = dir.to_owned();
        tokio::task::spawn_blocking(move || Self::open(&dir, check)).await?
    }

    pub fn open(dir: &Path, check: bool) -> Result<Option<Self>> {
        // Drop trailing separators and "." before inspecting the final component.
        let normalized: std::path::PathBuf = dir.components().collect();
        let dir = normalized.as_path();
        if !entry_exists(dir)? {
            let absolute = std::path::absolute(dir)?;
            if absolute
                .components()
                .any(|c| c == std::path::Component::ParentDir)
            {
                let mut prefix = std::path::PathBuf::new();
                for part in absolute.components() {
                    if part == std::path::Component::ParentDir {
                        ensure!(
                            prefix.is_dir(),
                            "cannot resolve .. after a missing CA path component"
                        );
                    }
                    prefix.push(part);
                }
            }
            if check {
                let mut parent = absolute.parent().context("missing CA parent")?;
                while !entry_exists(parent)? {
                    parent = parent.parent().context("missing CA parent")?;
                }
                can_create(parent, true)?;
                return Ok(None);
            }
            #[cfg(windows)]
            windows::create(dir)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
                let mut missing = Vec::new();
                for path in absolute.ancestors() {
                    if entry_exists(path)? {
                        break;
                    }
                    missing.push(path);
                }
                for path in missing.into_iter().rev() {
                    match fs::DirBuilder::new().mode(0o700).create(path) {
                        Ok(()) => fs::set_permissions(path, fs::Permissions::from_mode(0o700))?,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        private(dir, true)?;
        let key = dir.join("ca.key");
        let cert = dir.join("ca.pem");
        // A second starter may observe the gap between publishing the two files.
        let lock = dir.join("initialize.lock");
        let mut has_key = entry_exists(&key)?;
        let mut has_cert = entry_exists(&cert)?;
        let need_pair = !has_key || !has_cert;
        let initializing = if need_pair && (!check || entry_exists(&lock)?) {
            if entry_exists(&lock)? {
                ensure!(
                    lock.symlink_metadata()?.is_file(),
                    "expected regular CA initialization lock"
                );
            }
            let file = if check {
                fs::File::open(&lock)?
            } else {
                let mut options = fs::File::options();
                options.read(true).write(true);
                match options.create_new(true).open(&lock) {
                    Ok(file) => {
                        #[cfg(unix)]
                        owner_only(&file)?;
                        file
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                        options.create_new(false).open(&lock)?
                    }
                    Err(err) => return Err(err.into()),
                }
            };
            let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                match if check {
                    file.try_lock_shared()
                } else {
                    file.try_lock()
                } {
                    Ok(()) => break,
                    Err(fs::TryLockError::WouldBlock) if std::time::Instant::now() < until => {
                        std::thread::sleep(std::time::Duration::from_millis(25))
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            has_key = entry_exists(&key)?;
            has_cert = entry_exists(&cert)?;
            Some(file)
        } else {
            None
        };
        ensure!(
            has_key == has_cert,
            "incomplete CA in {}: restore {}",
            dir.display(),
            if has_key { "ca.pem" } else { "ca.key" }
        );
        if !has_key {
            can_create(dir, false)?;
            if check {
                if initializing.is_some() {
                    fs::File::options()
                        .read(true)
                        .write(true)
                        .open(&lock)
                        .context("initialization lock must be writable")?;
                }
                return Ok(None);
            }
            let pair = KeyPair::generate()?;
            let mut root = CertificateParams::default();
            root.distinguished_name = DistinguishedName::new();
            root.distinguished_name
                .push(DnType::CommonName, "BKMSD Local Download CA");
            root.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
            root.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            root.not_before = OffsetDateTime::now_utc() - Duration::days(1);
            root.not_after = root.not_before + Duration::days(3650);
            let pem = root.self_signed(&pair)?.pem();
            save_pair(dir, &pair.serialize_pem(), &pem)?;
        }
        private(&key, false)?;
        ensure!(
            cert.symlink_metadata()?.is_file(),
            "expected regular CA certificate"
        );
        let pair = KeyPair::from_pem(&fs::read_to_string(key)?)?;
        let der = CertificateDer::from_pem_file(cert)?;
        CertifiedKey::from_der(
            vec![der.clone()],
            PrivatePkcs8KeyDer::from(pair.serialize_der()).into(),
            &ring::default_provider(),
        )?
        .keys_match()?;
        let (remaining, root) = x509_parser::parse_x509_certificate(&der)?;
        ensure!(remaining.is_empty(), "trailing data in CA certificate");
        let not_before = root.validity().not_before.to_datetime();
        let not_after = root.validity().not_after.to_datetime();
        ensure!(
            root.basic_constraints()?.is_some_and(|bc| bc.value.ca)
                && root.key_usage()?.is_none_or(|ku| ku.value.key_cert_sign())
                && root
                    .extended_key_usage()?
                    .is_none_or(|eku| eku.value.any || eku.value.server_auth),
            "certificate cannot sign TLS server certificates; replace the local CA"
        );
        let ca = Self {
            endpoints: Default::default(),
            issuer: Issuer::from_ca_cert_der(&der, pair)?,
            der,
            not_before,
            not_after,
        };
        ca.check_time(OffsetDateTime::now_utc())?;
        Ok(Some(ca))
    }

    fn check_time(&self, now: OffsetDateTime) -> Result<()> {
        ensure!(
            now >= self.not_before,
            "local CA is not yet valid; check the system clock or renew the CA"
        );
        ensure!(
            now < self.not_after,
            "local CA expired; remove its trust entry and renew the CA"
        );
        Ok(())
    }

    pub fn der(&self) -> &[u8] {
        self.der.as_ref()
    }

    pub fn endpoint(&self, authority: Authority) -> Result<Endpoint> {
        let now = OffsetDateTime::now_utc();
        self.check_time(now)?;
        // Bound retained leaf keys and reuse only within their validity window.
        let mut cache = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
        cache.retain(|(created, _)| *created <= now && now - *created < Duration::hours(1));
        if let Some((_, endpoint)) = cache
            .iter()
            .find(|(_, endpoint)| endpoint.matches(&authority))
        {
            return Ok(endpoint.clone());
        }
        drop(cache);
        let pair = KeyPair::generate()?;
        let mut leaf = CertificateParams::new(vec![authority.host().to_ascii_lowercase()])?;
        leaf.distinguished_name = DistinguishedName::new();
        leaf.use_authority_key_identifier_extension = true;
        leaf.not_before = (now - Duration::minutes(5)).max(self.not_before);
        leaf.not_after = (leaf.not_before + Duration::days(7)).min(self.not_after);
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let cert = leaf.signed_by(&pair, &self.issuer)?;
        let endpoint = Endpoint::new(
            authority,
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(pair.serialize_der()).into(),
        )?;
        let mut cache = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
        if cache.len() >= 64 {
            cache.pop_front();
        }
        cache.push_back((now, endpoint.clone()));
        Ok(endpoint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn cannot_initialize_under_read_only_parent() {
        use std::os::unix::fs::PermissionsExt;
        if rustix::process::geteuid().is_root() {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o500)).unwrap();
        let missing = tmp.path().join("missing");
        assert!(LocalCa::open(&missing.join("ca"), true).is_err());
        assert!(!missing.exists());
    }

    #[test]
    fn simultaneous_first_starts_share_one_ca() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        std::thread::scope(|scope| {
            let load = || LocalCa::open(&dir, false).unwrap().unwrap();
            let first = scope.spawn(load);
            let second = load();
            assert_eq!(first.join().unwrap().der(), second.der());
        });
    }

    #[test]
    fn only_dns_names_use_local_signing() {
        assert!(is_dns("downloads.example.org"));
        for host in ["127.0.0.1", "[::1]", "*.example.org", "example.org."] {
            assert!(!is_dns(host), "{host}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn check_rejects_dangling_links_without_creating_material() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        for path in [dir.clone(), dir.join("ca.key"), dir.join("ca.pem")] {
            symlink("missing", &path).unwrap();
            assert!(LocalCa::open(&dir, true).is_err());
            assert!(LocalCa::open(&dir.join("."), true).is_err());
            assert!(path.is_symlink());
            fs::remove_file(&path).unwrap();
            if path == dir {
                use std::os::unix::fs::DirBuilderExt;
                fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
            }
            assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        }
    }

    #[test]
    fn incomplete_or_mismatched_material_is_never_replaced() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        let other = tmp.path().join("other");
        LocalCa::open(&dir, false).unwrap();
        LocalCa::open(&other, false).unwrap();
        let cert = dir.join("ca.pem");
        fs::copy(other.join("ca.pem"), &cert).unwrap();
        assert!(LocalCa::open(&dir, true).is_err());
        fs::remove_file(&cert).unwrap();
        assert!(LocalCa::open(&dir, false).is_err());
        assert!(!cert.exists());
    }

    #[test]
    fn failed_certificate_publication_allows_retry() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        LocalCa::open(&dir, false).unwrap();
        fs::remove_file(dir.join("ca.key")).unwrap();
        let cert = dir.join("ca.pem");
        let original = fs::read(&cert).unwrap();
        assert!(save_pair(&dir, "new key", "new certificate").is_err());
        assert!(!dir.join("ca.key").exists());
        assert_eq!(fs::read(&cert).unwrap(), original);
        fs::remove_file(cert).unwrap();
        let ca = LocalCa::open(&dir, false).unwrap().unwrap();
        assert_eq!(ca.der(), LocalCa::open(&dir, true).unwrap().unwrap().der());
    }

    #[test]
    fn rejects_invalid_signing_material() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        LocalCa::open(&dir, false).unwrap();
        let pair = KeyPair::from_pem(&fs::read_to_string(dir.join("ca.key")).unwrap()).unwrap();
        let now = OffsetDateTime::now_utc();
        let mut root = CertificateParams::default();
        let reject = |params: &CertificateParams, reason: &str| {
            fs::write(dir.join("ca.pem"), params.self_signed(&pair).unwrap().pem()).unwrap();
            let error = LocalCa::open(&dir, true).err().unwrap();
            assert!(error.to_string().contains(reason), "{error}");
        };
        reject(&root, "cannot sign");
        root.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        root.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        reject(&root, "cannot sign");
        root.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        root.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        reject(&root, "cannot sign");
        root.extended_key_usages.clear();
        root.not_after = now - Duration::days(1);
        reject(&root, "expired");
        root.not_before = now + Duration::days(1);
        root.not_after = now + Duration::days(2);
        reject(&root, "not yet valid");
    }

    #[cfg(unix)]
    #[test]
    fn reject_exposed_private_key() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("ca");
        LocalCa::open(&dir, false).unwrap();
        let key = dir.join("ca.key");
        fs::set_permissions(key, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(LocalCa::open(&dir, false).is_err());
    }
}

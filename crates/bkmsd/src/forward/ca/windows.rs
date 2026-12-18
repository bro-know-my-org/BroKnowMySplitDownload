//! Windows PowerShell uses .NET Framework's security-aware CreateDirectory overload.
use anyhow::{Context, Result, ensure};
use std::{
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn run(path: &Path, script: &str) -> Result<()> {
    let mut child = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command"])
        .arg(format!(
            r#"$ErrorActionPreference = 'Stop'
            $path = $env:BKMSD_CA_PATH
            $user = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
            {script}"#
        ))
        .env("BKMSD_CA_PATH", std::path::absolute(path)?)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .context("run Windows PowerShell to secure local CA")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    // Inherit stderr so diagnostics cannot fill an unread pipe while we wait.
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(25)),
            result => {
                child
                    .kill()
                    .context("terminate PowerShell CA permissions check")?;
                let _ = child.wait();
                result.context("wait for PowerShell CA permissions check")?;
                anyhow::bail!("PowerShell timed out securing {}", path.display());
            }
        }
    };
    ensure!(
        status.success(),
        "cannot ensure private CA permissions on {} ({status})",
        path.display()
    );
    Ok(())
}

pub(super) fn create(dir: &Path) -> Result<()> {
    // Apply the protected DACL at creation. Never change an existing directory's ACL.
    run(
        dir,
        r#"
        $acl = [System.Security.AccessControl.DirectorySecurity]::new()
        $acl.SetOwner($user)
        $acl.SetAccessRuleProtection($true, $false)
        $acl.AddAccessRule([System.Security.AccessControl.FileSystemAccessRule]::new(
            $user, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow'))
        [void][System.IO.Directory]::CreateDirectory($path, $acl)
        "#,
    )
}

pub(super) fn validate(path: &Path) -> Result<()> {
    run(
        path,
        r#"
        if ([System.IO.File]::GetAttributes($path) -band [System.IO.FileAttributes]::ReparsePoint) {
            throw 'CA path must not be a reparse point'
        }
        $item = if ([IO.Directory]::Exists($path)) { [IO.DirectoryInfo]::new($path) } else { [IO.FileInfo]::new($path) }
        $acl = $item.GetAccessControl()
        $raw = [System.Security.AccessControl.RawSecurityDescriptor]::new(
            $acl.GetSecurityDescriptorBinaryForm(), 0)
        $trusted = @($user.Value, 'S-1-5-18', 'S-1-5-32-544')
        if ($raw.Owner.Value -notin $trusted -or $null -eq $raw.DiscretionaryAcl) {
            throw 'CA requires a trusted owner and a private DACL'
        }
        foreach ($ace in $raw.DiscretionaryAcl) {
            if ($ace.AceType -eq 'AccessDenied') { continue }
            if ($ace.AceType -ne 'AccessAllowed' -or $ace.SecurityIdentifier.Value -notin $trusted) {
                throw 'Restrict CA access to the current user, SYSTEM and Administrators'
            }
        }
        "#,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forward::ca::LocalCa;

    #[test]
    fn reject_shared_directory_and_key() {
        let tmp = tempfile::tempdir().unwrap();
        for name in ["directory", "key"] {
            let dir = tmp.path().join(name);
            LocalCa::open(&dir, false).unwrap();
            let path = if name == "key" {
                dir.join("ca.key")
            } else {
                dir.clone()
            };
            run(
                &path,
                r#"
                $item = if ([IO.Directory]::Exists($path)) { [IO.DirectoryInfo]::new($path) } else { [IO.FileInfo]::new($path) }
                $acl = $item.GetAccessControl()
                $everyone = [System.Security.Principal.SecurityIdentifier]::new('S-1-1-0')
                $acl.AddAccessRule([System.Security.AccessControl.FileSystemAccessRule]::new(
                    $everyone, 'Read', 'Allow'))
                $item.SetAccessControl($acl)
                "#,
            )
            .unwrap();
            assert!(LocalCa::open(&dir, true).is_err());
        }
    }
}

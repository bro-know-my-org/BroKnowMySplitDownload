//! The statistics directory applies a protected, inheritable current-user DACL.
use super::*;
use std::{
    ffi::c_void,
    io,
    mem::{size_of, zeroed},
    os::windows::ffi::OsStrExt,
    os::windows::fs::MetadataExt,
    ptr::null_mut,
};
use windows_sys::Win32::{
    Foundation::{CloseHandle, HANDLE, LocalFree},
    Security::{
        ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_REVISION, AddAccessAllowedAceEx,
        Authorization::{GetNamedSecurityInfoW, SE_FILE_OBJECT, SetNamedSecurityInfoW},
        CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetLengthSid,
        GetSecurityDescriptorControl, GetTokenInformation, InitializeAcl,
        InitializeSecurityDescriptor, IsWellKnownSid, OBJECT_INHERIT_ACE,
        OWNER_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR,
        PSID, SE_DACL_PROTECTED, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
        SetSecurityDescriptorControl, SetSecurityDescriptorDacl, SetSecurityDescriptorOwner,
        TOKEN_QUERY, TOKEN_USER, TokenUser, WinBuiltinAdministratorsSid, WinLocalSystemSid,
    },
    Storage::FileSystem::{CreateDirectoryW, FILE_ALL_ACCESS, FILE_ATTRIBUTE_REPARSE_POINT},
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

fn wide(path: &Path, i18n: I18n) -> Result<Vec<u16>> {
    let mut value: Vec<u16> = path.as_os_str().encode_wide().collect();
    ensure!(!value.contains(&0), i18n.text("cli.stats.path.invalid"));
    value.push(0);
    Ok(value)
}

fn check_success(success: i32) -> Result<()> {
    if success == 0 {
        Err(io::Error::last_os_error().into())
    } else {
        Ok(())
    }
}

struct User(Vec<usize>);

impl User {
    fn current() -> Result<Self> {
        let mut token: HANDLE = null_mut();
        // SAFETY: token points to initialized writable storage for a process token.
        check_success(unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) })?;
        // SAFETY: the first call queries the buffer size; the second writes into aligned storage.
        unsafe {
            let mut length = 0;
            GetTokenInformation(token, TokenUser, null_mut(), 0, &mut length);
            let mut buffer = vec![0usize; (length as usize).div_ceil(size_of::<usize>())];
            let result = GetTokenInformation(
                token,
                TokenUser,
                buffer.as_mut_ptr().cast(),
                length,
                &mut length,
            );
            let checked = check_success(result).map(|()| Self(buffer));
            CloseHandle(token);
            checked
        }
    }

    fn sid(&self) -> PSID {
        // SAFETY: GetTokenInformation returned a TOKEN_USER and its SID inside this buffer.
        unsafe { (*self.0.as_ptr().cast::<TOKEN_USER>()).User.Sid }
    }
}

pub fn create(path: &Path, i18n: I18n) -> Result<()> {
    let path = wide(path, i18n)?;
    let user = User::current()?;
    // SAFETY: all Win32 buffers live until CreateDirectoryW returns and are correctly aligned.
    unsafe {
        let sid = user.sid();
        let acl_len = size_of::<ACL>() + size_of::<ACCESS_ALLOWED_ACE>() - size_of::<u32>()
            + GetLengthSid(sid) as usize;
        let mut buffer = vec![0usize; acl_len.div_ceil(size_of::<usize>())];
        let acl: *mut ACL = buffer.as_mut_ptr().cast();
        check_success(InitializeAcl(acl, acl_len as u32, ACL_REVISION))?;
        check_success(AddAccessAllowedAceEx(
            acl,
            ACL_REVISION,
            OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE,
            FILE_ALL_ACCESS,
            sid,
        ))?;
        let mut descriptor: SECURITY_DESCRIPTOR = zeroed();
        let sd: PSECURITY_DESCRIPTOR = (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast();
        check_success(InitializeSecurityDescriptor(sd, 1))?;
        check_success(SetSecurityDescriptorOwner(sd, sid, 0))?;
        check_success(SetSecurityDescriptorDacl(sd, 1, acl, 0))?;
        check_success(SetSecurityDescriptorControl(
            sd,
            SE_DACL_PROTECTED,
            SE_DACL_PROTECTED,
        ))?;
        let attrs = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        };
        create_protected(&path, &attrs, acl)
    }
}

fn create_protected(path: &[u16], attrs: &SECURITY_ATTRIBUTES, acl: *mut ACL) -> Result<()> {
    // SAFETY: callers keep the null-terminated path and descriptor with its ACL alive.
    unsafe {
        check_success(CreateDirectoryW(path.as_ptr(), attrs))?;
        let result = SetNamedSecurityInfoW(
            path.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            acl,
            null_mut(),
        );
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result as i32).into());
        }
        Ok(())
    }
}

struct Descriptor(PSECURITY_DESCRIPTOR);

impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: this pointer was allocated by GetNamedSecurityInfoW.
        unsafe { LocalFree(self.0) };
    }
}

pub fn check(path: &Path, directory: bool, i18n: I18n) -> Result<()> {
    let meta = path.symlink_metadata()?;
    ensure!(
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
            && if directory {
                meta.is_dir()
            } else {
                meta.is_file()
            },
        i18n.text("cli.stats.path.regular_required")
    );
    let path = wide(path, i18n)?;
    let user = User::current()?;
    // SAFETY: Windows initializes the outputs on success; the descriptor owns the returned pointers.
    unsafe {
        let mut owner = null_mut();
        let mut acl = null_mut();
        let mut descriptor = Descriptor(null_mut());
        let result = GetNamedSecurityInfoW(
            path.as_ptr(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor.0,
        );
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result as i32).into());
        }
        ensure!(
            !owner.is_null()
                && !acl.is_null()
                && (EqualSid(owner, user.sid()) != 0
                    || !directory
                        && (IsWellKnownSid(owner, WinBuiltinAdministratorsSid) != 0
                            || IsWellKnownSid(owner, WinLocalSystemSid) != 0)),
            i18n.text("cli.stats.path.dacl_owner")
        );
        let mut control = 0;
        let mut revision = 0;
        check_success(GetSecurityDescriptorControl(
            descriptor.0,
            &mut control,
            &mut revision,
        ))?;
        let mut file_inherit = false;
        for index in 0..u32::from((*acl).AceCount) {
            let mut ace: *mut c_void = null_mut();
            check_success(GetAce(acl, index, &mut ace))?;
            let header = &*ace.cast::<ACE_HEADER>();
            ensure!(
                header.AceType == 0
                    && usize::from(header.AceSize) >= size_of::<ACCESS_ALLOWED_ACE>(),
                i18n.text("cli.stats.path.dacl_unexpected_ace")
            );
            let ace = &*ace.cast::<ACCESS_ALLOWED_ACE>();
            let sid = (&raw const ace.SidStart).cast_mut().cast();
            let current = EqualSid(sid, user.sid()) != 0;
            ensure!(
                current
                    || IsWellKnownSid(sid, WinBuiltinAdministratorsSid) != 0
                    || IsWellKnownSid(sid, WinLocalSystemSid) != 0,
                i18n.text("cli.stats.path.dacl_access")
            );
            file_inherit |= current
                && u32::from(header.AceFlags) & OBJECT_INHERIT_ACE != 0
                && ace.Mask & FILE_ALL_ACCESS == FILE_ALL_ACCESS;
        }
        ensure!(
            !directory || control & SE_DACL_PROTECTED != 0,
            i18n.text("cli.stats.path.dacl_protected")
        );
        ensure!(
            !directory || file_inherit,
            i18n.text("cli.stats.path.dacl_inheritance")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        SDDL_REVISION_1,
    };
    use windows_sys::Win32::Security::GetSecurityDescriptorDacl;

    fn fixture(path: &Path, file_inherit: bool) -> Result<()> {
        let user = User::current()?;
        let path = wide(path, I18n::default())?;
        // SAFETY: Both conversion APIs allocate their outputs. The descriptor
        // lives until directory creation completes and owns all ACL storage.
        unsafe {
            let mut sid = null_mut();
            check_success(ConvertSidToStringSidW(user.sid(), &mut sid))?;
            let len = (0..).find(|&i| *sid.add(i) == 0).unwrap();
            let sid_text = String::from_utf16_lossy(std::slice::from_raw_parts(sid, len));
            LocalFree(sid.cast());
            let user_flags = if file_inherit { "OICI" } else { "" };
            let sddl = format!(
                "O:{sid_text}D:P(A;{user_flags};FA;;;{sid_text})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)"
            );
            let sddl = sddl.encode_utf16().chain([0]).collect::<Vec<_>>();
            let mut descriptor = Descriptor(null_mut());
            check_success(ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor.0,
                null_mut(),
            ))?;
            let attrs = SECURITY_ATTRIBUTES {
                nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: descriptor.0,
                bInheritHandle: 0,
            };
            let mut present = 0;
            let mut defaulted = 0;
            let mut acl = null_mut();
            check_success(GetSecurityDescriptorDacl(
                descriptor.0,
                &mut present,
                &mut acl,
                &mut defaulted,
            ))?;
            ensure!(
                present != 0 && !acl.is_null(),
                "fixture requires an explicit DACL"
            );
            create_protected(&path, &attrs, acl)
        }
    }

    #[test]
    fn accepts_system_principals_but_requires_protection_and_user_inheritance() -> Result<()> {
        let root = tempfile::tempdir()?;
        let protected = root.path().join("private");
        fixture(&protected, true)?;
        check(&protected, true, I18n::default())?;
        create_database_file(&protected)?;
        assert!(prepare(&protected, false, I18n::default())?);

        let inherited = protected.join("inherited");
        fs::create_dir(&inherited)?;
        assert!(check(&inherited, true, I18n::default()).is_err());

        let no_file_grant = root.path().join("directory-grant-only");
        fixture(&no_file_grant, false)?;
        let error = check(&no_file_grant, true, I18n::default()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "statistics directory requires current-user file inheritance"
        );
        Ok(())
    }
}

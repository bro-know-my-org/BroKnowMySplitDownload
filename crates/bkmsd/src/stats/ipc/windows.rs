use std::ffi::c_void;
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::null_mut;
use std::time::Duration;

use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};
use windows_sys::Win32::Foundation::{ERROR_NO_DATA, ERROR_PIPE_BUSY, LocalFree};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SDDL_REVISION_1, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{
    EqualSid, GetTokenInformation, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES,
    SECURITY_MAX_SID_SIZE, TOKEN_QUERY, TOKEN_USER, TokenUser,
};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

pub struct Endpoint(String);

impl Endpoint {
    pub fn new(_root: &Path, id: &str) -> Self {
        Self(format!(r"\\.\pipe\bkmsd-stats-{id}"))
    }

    pub fn listen(&self) -> io::Result<Listener> {
        let sid = with_user_sid(sid_string)?;
        let descriptor = format!("O:{sid}D:P(A;;GA;;;{sid})")
            .encode_utf16()
            .chain([0])
            .collect::<Vec<_>>();
        let pending = make_pipe(&self.0, &descriptor, true)?;
        Ok(Listener {
            name: self.0.clone(),
            descriptor,
            pending,
        })
    }

    pub async fn connect(&self) -> io::Result<NamedPipeClient> {
        loop {
            // Tokio's default SECURITY_IDENTIFICATION prevents impersonation.
            match ClientOptions::new().open(&self.0) {
                Ok(client) => {
                    with_user_sid(|sid| check_owner(&client, sid))?;
                    return Ok(client);
                }
                Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub fn remove(&self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Listener {
    name: String,
    descriptor: Vec<u16>,
    pending: NamedPipeServer,
}

impl Listener {
    pub async fn accept(&mut self) -> io::Result<Option<NamedPipeServer>> {
        let connected = match self.pending.connect().await {
            Ok(()) => true,
            Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA as i32) => false,
            Err(error) => return Err(error),
        };
        for _ in 0..3 {
            match make_pipe(&self.name, &self.descriptor, false) {
                Ok(next) => {
                    let old = std::mem::replace(&mut self.pending, next);
                    return Ok(connected.then_some(old));
                }
                Err(error) if error.kind() == io::ErrorKind::PermissionDenied => return Err(error),
                Err(_) => tokio::time::sleep(Duration::from_millis(30)).await,
            }
        }
        Err(io::Error::other("could not allocate a named pipe instance"))
    }
}

struct LocalMemory(*mut c_void);

impl Drop for LocalMemory {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: the owning API allocated this pointer with LocalAlloc.
            unsafe { LocalFree(self.0) };
        }
    }
}

fn with_user_sid<T>(f: impl FnOnce(PSID) -> io::Result<T>) -> io::Result<T> {
    let mut token = null_mut();
    // SAFETY: token is an out pointer to a HANDLE, and the process handle is valid.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: OpenProcessToken transferred ownership of this handle on success.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    const WORDS: usize =
        (size_of::<TOKEN_USER>() + SECURITY_MAX_SID_SIZE as usize).div_ceil(size_of::<usize>());
    let mut storage = [0usize; WORDS];
    let mut written = 0;
    // SAFETY: storage is suitably aligned, with room for TOKEN_USER and a full SID.
    let sid = unsafe {
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            storage.as_mut_ptr().cast(),
            size_of_val(&storage) as u32,
            &mut written,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        (*storage.as_ptr().cast::<TOKEN_USER>()).User.Sid
    };
    f(sid)
}

fn sid_string(sid: PSID) -> io::Result<String> {
    let mut text = null_mut();
    // SAFETY: sid points into the live TOKEN_USER buffer. The result is a
    // LocalAlloc-owned, NUL-terminated UTF-16 string on success.
    unsafe {
        if ConvertSidToStringSidW(sid, &mut text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let _text = LocalMemory(text.cast());
        let length = (0..).take_while(|&index| *text.add(index) != 0).count();
        Ok(String::from_utf16_lossy(std::slice::from_raw_parts(
            text, length,
        )))
    }
}

fn make_pipe(name: &str, sddl: &[u16], first: bool) -> io::Result<NamedPipeServer> {
    let mut descriptor = LocalMemory(null_mut());
    // SAFETY: sddl is NUL-terminated and CreateNamedPipe copies the attributes
    // and security descriptor before returning.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor.0,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        ServerOptions::new()
            .reject_remote_clients(true)
            .first_pipe_instance(first)
            .create_with_security_attributes_raw(
                name,
                (&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
            )
    }
}

fn check_owner(client: &NamedPipeClient, sid: PSID) -> io::Result<()> {
    let mut owner = null_mut();
    let mut descriptor = LocalMemory(null_mut());
    // SAFETY: the client handle and token SID are live. owner points into the
    // caller-owned descriptor returned by GetSecurityInfo on success.
    unsafe {
        let status = GetSecurityInfo(
            client.as_raw_handle(),
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor.0,
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        if owner.is_null() || EqualSid(owner, sid) == 0 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(())
}

use std::{
    io,
    os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::{NonNull, null_mut},
};

use anyhow::{Result, ensure};
use interprocess::{
    local_socket::tokio::Stream, os::windows::security_descriptor::SecurityDescriptor,
};
use widestring::{U16CStr, U16CString};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{ConvertSidToStringSidW, GetSecurityInfo, SE_FILE_OBJECT},
        EqualSid, GetTokenInformation, OWNER_SECURITY_INFORMATION, PSID, TOKEN_QUERY, TOKEN_USER,
        TokenUser,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

struct LocalAllocation(NonNull<std::ffi::c_void>);

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        // SAFETY: this allocation came from a Win32 API that requires LocalFree.
        unsafe { LocalFree(self.0.as_ptr()) };
    }
}

struct User(Vec<usize>);

impl User {
    fn current() -> Result<Self> {
        let mut raw = null_mut();
        // SAFETY: the process pseudo-handle is valid and raw is an out-parameter.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: OpenProcessToken returned an owned handle.
        let token = unsafe { OwnedHandle::from_raw_handle(raw) };
        let mut bytes = 0;
        // SAFETY: a null, zero-length buffer asks the API for its required length.
        unsafe { GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut bytes) };
        ensure!(
            bytes as usize >= size_of::<TOKEN_USER>(),
            "invalid Windows user token length"
        );
        let mut storage = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
        // SAFETY: storage is aligned for TOKEN_USER and holds at least bytes bytes.
        if unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                storage.as_mut_ptr().cast(),
                bytes,
                &mut bytes,
            )
        } == 0
        {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self(storage))
    }

    fn sid(&self) -> PSID {
        // SAFETY: current filled this allocation with TOKEN_USER and its SID.
        unsafe { (*self.0.as_ptr().cast::<TOKEN_USER>()).User.Sid }
    }
}

pub fn descriptor() -> Result<SecurityDescriptor> {
    let user = User::current()?;
    let mut raw = null_mut();
    // SAFETY: user owns this valid SID for the duration of the call.
    if unsafe { ConvertSidToStringSidW(user.sid(), &mut raw) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    let _allocation = LocalAllocation(NonNull::new(raw.cast()).expect("successful SID conversion"));
    // SAFETY: successful conversion returns a null-terminated UTF-16 string.
    let sid = unsafe { U16CStr::from_ptr_str(raw) }.to_string()?;
    let sddl = U16CString::from_str(format!("O:{sid}D:P(A;;GA;;;{sid})"))?;
    Ok(SecurityDescriptor::deserialize(&sddl)?)
}

pub fn validate_owner(stream: &Stream) -> Result<()> {
    let Stream::NamedPipe(pipe) = stream;
    let user = User::current()?;
    let mut owner = null_mut();
    let mut raw = null_mut();
    // SAFETY: the stream owns this valid handle and all out-parameters are live.
    let status = unsafe {
        GetSecurityInfo(
            pipe.as_handle().as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut raw,
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32).into());
    }
    let _allocation = LocalAllocation(NonNull::new(raw.cast()).expect("successful security query"));
    // SAFETY: the descriptor and user allocations keep both SIDs live.
    ensure!(
        !owner.is_null() && unsafe { EqualSid(owner, user.sid()) } != 0,
        "desktop endpoint belongs to another user"
    );
    Ok(())
}

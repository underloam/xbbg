//! Keeps stdout for protocol messages.
//!
//! The client reads stdout as a stream of JSON messages, but the server is not alone in its
//! process: without a logging callback the Bloomberg SDK prints its warnings to stdout, for
//! example when a session cannot connect. [`claim`] takes the stream for the server and leaves
//! stderr in its place, so those lines join the rest of the log.

use std::fs::File;
use std::io;
#[cfg(windows)]
use std::mem::MaybeUninit;
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd};
#[cfg(windows)]
use std::os::windows::io::{AsHandle, AsRawHandle, RawHandle};
#[cfg(windows)]
use std::slice;

/// Returns the process's stdout, and makes stderr the stdout of everything else in the process.
///
/// Call it before the Bloomberg runtime loads: on Windows that library brings a C runtime of its
/// own, which decides where stdout goes once, when it is loaded.
pub(crate) fn claim() -> io::Result<File> {
    #[cfg(unix)]
    let protocol = io::stdout().as_fd().try_clone_to_owned()?;
    #[cfg(windows)]
    let protocol = io::stdout().as_handle().try_clone_to_owned()?;
    redirect_to_stderr()?;
    Ok(protocol.into())
}

#[cfg(unix)]
fn redirect_to_stderr() -> io::Result<()> {
    unsafe extern "C" {
        fn dup2(from: i32, to: i32) -> i32;
    }

    // SAFETY: both are standard descriptors, open for the life of the process.
    if unsafe { dup2(io::stderr().as_raw_fd(), io::stdout().as_raw_fd()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
fn redirect_to_stderr() -> io::Result<()> {
    const STD_OUTPUT_HANDLE: u32 = -11_i32 as u32;

    /// `STARTUPINFOW`, read for the two fields that a parent process fills for C runtimes.
    #[repr(C)]
    struct StartupInfo {
        _size: u32,
        _names: [*mut u16; 3],
        _window: [u32; 8],
        _show_window: u16,
        files_len: u16,
        files: *mut u8,
        _standard_handles: [RawHandle; 3],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetStdHandle(which: u32, handle: RawHandle) -> i32;
        fn GetStartupInfoW(info: *mut StartupInfo);
    }

    let stderr = io::stderr().as_raw_handle();
    // SAFETY: stderr's handle stays open for the life of the process.
    if unsafe { SetStdHandle(STD_OUTPUT_HANDLE, stderr) } == 0 {
        return Err(io::Error::last_os_error());
    }

    let mut info = MaybeUninit::<StartupInfo>::zeroed();
    // SAFETY: the call fills the structure, for which all zeros is a valid value too.
    let info = unsafe {
        GetStartupInfoW(info.as_mut_ptr());
        info.assume_init()
    };
    if !info.files.is_null() {
        // SAFETY: the list is `files_len` bytes of this process's own memory. Only a C runtime
        // that is being loaded reads it, and none is.
        let files = unsafe { slice::from_raw_parts_mut(info.files, info.files_len.into()) };
        replace_listed_stdout(files, stderr);
    }
    Ok(())
}

/// Replaces stdout in the list of open files that a parent process passes to C runtimes.
///
/// Node and Bun, which many MCP hosts run on, pass one, and a C runtime asks for the standard
/// handle only without it. The list is a count, a byte of flags per file and a handle per file.
#[cfg(windows)]
fn replace_listed_stdout(files: &mut [u8], handle: RawHandle) {
    const STDOUT: usize = 1;
    const HANDLE_BYTES: usize = size_of::<RawHandle>();

    let Some((count, files)) = files.split_first_chunk_mut() else {
        return;
    };
    let count = u32::from_ne_bytes(*count) as usize;
    if count > STDOUT
        && let Some(handles) = files.get_mut(count..)
        && let Some(listed) = handles.as_chunks_mut::<HANDLE_BYTES>().0.get_mut(STDOUT)
    {
        *listed = handle.addr().to_ne_bytes();
    }
}

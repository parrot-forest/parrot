// SPDX-License-Identifier: AGPL-3.0-only
//! Terminal CLI notifications share the host's shutdown path.
use std::io::{self, Write};

#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};

#[cfg(target_os = "linux")]
fn pipe_writer(fd: BorrowedFd<'_>) -> io::Result<Option<std::fs::File>> {
    use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
    let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
    if !std::fs::metadata(&path).is_ok_and(|m| m.file_type().is_fifo()) {
        return Ok(None);
    }
    // SAFETY: the caller borrows the live descriptor for this operation.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if flags & libc::O_ACCMODE != libc::O_WRONLY || flags & libc::O_NONBLOCK != 0 {
        return Ok(None);
    }
    // dup would share flags with the supervisor. Reopen only a writable pipe.
    match std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
    {
        Ok(pipe) => Ok(Some(pipe)),
        Err(e) if e.raw_os_error() == Some(libc::ENXIO) => Err(io::ErrorKind::BrokenPipe.into()),
        // A pipe inherited across a privilege change may not be reopenable.
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn check_output(fd: BorrowedFd<'_>) -> io::Result<()> {
    let mut event = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: poll receives one live pollfd. Let the write report hangups.
    match unsafe { libc::poll(&mut event, 1, 0) } {
        -1 => Err(io::Error::last_os_error()),
        0 => Err(io::ErrorKind::WouldBlock.into()),
        _ => Ok(()),
    }
}

#[cfg(unix)]
pub(super) fn line(mut stream: impl Write + AsFd, line: &str) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if let Some(mut pipe) = pipe_writer(stream.as_fd())? {
        // A short write must never cause a retry of an already-emitted prefix.
        let n = pipe.write(line.as_bytes())?;
        return if n == line.len() {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "partial CLI notification",
            ))
        };
    }
    check_output(stream.as_fd())?;
    stream.write_all(line.as_bytes())?;
    stream.flush()
}

#[cfg(not(unix))]
pub(super) fn line(mut stream: impl Write, line: &str) -> io::Result<()> {
    stream.write_all(line.as_bytes())?;
    stream.flush()
}

pub(super) fn diagnostic(message: std::fmt::Arguments<'_>) -> io::Result<()> {
    line(io::stderr(), &format!("{message}\n"))
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn reopened_writer_observes_late_backpressure_without_changing_parent_flags() {
    let (_reader, writer) = io::pipe().unwrap();
    let flags = |fd: BorrowedFd<'_>| {
        // SAFETY: the borrowed descriptor is live during F_GETFL.
        let value = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
        assert!(value >= 0);
        value
    };
    let original = flags(writer.as_fd());
    assert_eq!(original & libc::O_NONBLOCK, 0);
    let mut notification = pipe_writer(writer.as_fd()).unwrap().unwrap();
    assert_ne!(flags(notification.as_fd()) & libc::O_NONBLOCK, 0);
    assert_eq!(flags(writer.as_fd()), original);
    check_output(notification.as_fd()).unwrap();
    // A second writer consumes the capacity between readiness and the write.
    let mut other = notification.try_clone().unwrap();
    for bytes in [&[0; 4096][..], &[0][..]] {
        loop {
            match other.write(bytes) {
                Ok(n) => assert_ne!(n, 0),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
    }
    assert_eq!(
        notification.write(b"ready\n").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(flags(writer.as_fd()), original);
}

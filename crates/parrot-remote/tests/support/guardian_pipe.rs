// SPDX-License-Identifier: AGPL-3.0-only
//! Use only in an isolated child. No unrelated concurrent spawn may inherit this pipe.
use std::io::{self, Read};
use std::os::fd::AsRawFd;

pub struct InheritanceCheck(io::PipeReader, io::PipeWriter);

impl InheritanceCheck {
    pub fn new() -> Self {
        let (reader, writer) = io::pipe().unwrap();
        // SAFETY: both live descriptors are exclusively owned by this test.
        unsafe {
            assert_eq!(libc::fcntl(writer.as_raw_fd(), libc::F_SETFD, 0), 0);
            assert_eq!(
                libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK),
                0
            );
        }
        Self(reader, writer)
    }

    pub fn observe(mut self) -> io::Result<usize> {
        // SAFETY: the parent must still own its inheritable writer.
        assert_eq!(unsafe { libc::fcntl(self.1.as_raw_fd(), libc::F_GETFD) }, 0);
        drop(self.1);
        // An inherited writer keeps this read at WouldBlock until the guardian exits.
        self.0.read(&mut [0])
    }
}

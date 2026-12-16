//! Owned, unreaped session leaders pin the identity used for group retirement.
//! Callers never receive the Child, so they cannot accidentally reap it before
//! the last signal. Signals target every owned group in the session; retirement
//! also observes all session members. Deliberately escaping the session is not
//! contained.
mod liveness;
pub use liveness::has_live_group;
use std::os::unix::process::CommandExt;
use std::os::{fd::AsRawFd, unix::net::UnixStream};
use std::{
    io,
    process::{Child, Command},
    time::{Duration, Instant},
};

pub struct PinnedProcess {
    child: Option<Child>,
    result: Option<Result<(), String>>,
}

// Resolve the kernel ceiling before fork. A process can inherit descriptors
// above its current soft limit, so _SC_OPEN_MAX alone is insufficient.
#[cfg(target_os = "macos")]
fn descriptor_ceiling() -> io::Result<i32> {
    let mut value = 0i32;
    let mut len = std::mem::size_of_val(&value);
    // SAFETY: sysctl receives an integer-sized writable buffer and its length.
    if unsafe {
        libc::sysctlbyname(
            c"kern.maxfilesperproc".as_ptr(),
            (&mut value as *mut i32).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    } == -1
    {
        return Err(io::Error::last_os_error());
    }
    if len != std::mem::size_of_val(&value) || value <= 3 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(value)
}

#[cfg(target_os = "linux")]
fn descriptor_ceiling() -> io::Result<i32> {
    std::fs::read_to_string("/proc/sys/fs/nr_open")?
        .trim()
        .parse::<i32>()
        .ok()
        .filter(|limit| *limit > 3)
        .ok_or_else(|| io::ErrorKind::InvalidData.into())
}

// Only called after fork. Mark descriptors instead of closing them here:
// Command still needs its error pipe if setsid or exec fails.
fn isolate_descriptors(limit: i32) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    // SAFETY: this direct kernel call only marks the child's private fd table.
    if unsafe {
        libc::syscall(
            libc::SYS_close_range,
            3u32,
            u32::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    } == 0
    {
        return Ok(());
    }
    if limit <= 3 {
        return Err(io::Error::from_raw_os_error(libc::ENOSYS));
    }
    for fd in 3..limit {
        // SAFETY: fcntl is async-signal-safe, and holes in this range are normal.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(error);
            }
        }
    }
    Ok(())
}

impl PinnedProcess {
    /// Append the private control descriptor to the guardian's arguments.
    /// Inheritable application pipes must not keep unrelated owners alive.
    pub fn spawn_guardian(mut command: Command) -> io::Result<(Self, UnixStream)> {
        let (channel, inherited) = UnixStream::pair()?;
        // A host may have closed a standard stream. Keep the control endpoint
        // outside the range overwritten by Command's stdio setup.
        let inherited = if inherited.as_raw_fd() < 3 {
            inherited.try_clone()?
        } else {
            inherited
        };
        let fd = inherited.as_raw_fd();
        if fd < 3 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        command.arg(fd.to_string());
        #[cfg(target_os = "macos")]
        let limit = descriptor_ceiling()?;
        #[cfg(target_os = "linux")]
        let limit = descriptor_ceiling().unwrap_or(0);
        // SAFETY: no allocation or locks in the child. Only the inherited
        // endpoint loses CLOEXEC, and only in the child's descriptor table.
        unsafe {
            command.pre_exec(move || {
                isolate_descriptors(limit)?;
                if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = Self::spawn(command)?;
        drop(inherited);
        Ok((child, channel))
    }

    pub fn spawn(mut command: Command) -> io::Result<Self> {
        // setsid is async-signal-safe; the child becomes its own session and
        // group leader before executing the trusted guardian.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        command.spawn().map(|child| Self {
            child: Some(child),
            result: None,
        })
    }
    /// Terminal results are retained for repeated waiters. A timeout or failed
    /// session observation preserves ownership for a subsequent attempt.
    pub fn retire(&mut self, budget: Duration) -> Result<(), String> {
        if let Some(result) = &self.result {
            return result.clone();
        }
        if budget.is_zero() {
            return Err("group retirement budget must be positive".into());
        }
        let child = self.child.as_mut().expect("unretired group has an owner");
        let deadline = Instant::now()
            .checked_add(budget)
            .ok_or("group retirement deadline overflow")?;
        let mut signal_error = None;
        loop {
            // No competing child reaper or SIGCHLD=SIG_IGN is supported.
            // Detect ownership already lost before attempting any group signal.
            // ECHILD is a loss of ownership, never permission to use a stale ID.
            if let Err(error) = still_owned(child.id()) {
                let result = Err(format!("group identity no longer owned: {error}"));
                self.child.take();
                self.result = Some(result.clone());
                return result;
            }
            if let Err(mut failure) = signal_session_groups(child.id(), deadline) {
                // Even when enumeration is unavailable, the unreaped child
                // still pins its original group. Retire that anchor without
                // pretending that unobservable sibling groups were proven dead.
                if unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) } == -1 {
                    let error = io::Error::last_os_error();
                    if error.raw_os_error() != Some(libc::ESRCH) {
                        failure.push_str(&format!("; kill pinned gateway group: {error}"));
                    }
                }
                signal_error.get_or_insert(failure);
            }
            let observation_error = match liveness::has_live_session(child.id(), deadline) {
                Ok(false) => break,
                Ok(true) if Instant::now() < deadline => {
                    std::thread::sleep(
                        Duration::from_millis(10)
                            .min(deadline.saturating_duration_since(Instant::now())),
                    );
                    continue;
                }
                Ok(true) => "gateway session remained live at retirement deadline".to_owned(),
                Err(error) => error,
            };
            // Even a dead guardian pins the session. Reaping it before an
            // empty observation would make a retry unsafe for sibling groups.
            return Err(match signal_error {
                Some(error) if error != observation_error => {
                    format!("{error}; {observation_error}")
                }
                _ => observation_error,
            });
        }
        let result = loop {
            match child.try_wait() {
                Ok(Some(_)) => break Ok(()),
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(
                        Duration::from_millis(10)
                            .min(deadline.saturating_duration_since(Instant::now())),
                    );
                }
                Ok(None) => {
                    // Keep the unreaped identity for a later attempt or Drop.
                    // A timeout is not a completed retirement receipt.
                    return Err("gateway guardian reap deadline exceeded".into());
                }
                Err(error) => break Err(format!("wait gateway guardian: {error}")),
            }
        };
        self.child.take();
        self.result = Some(result.clone());
        result
    }
}

/// Signal every process group currently observed in the pinned session. The
/// guardian group is signalled last so the session identity remains anchored
/// while escaped Ray groups are enumerated and retired.
fn signal_session_groups(session: u32, deadline: Instant) -> Result<(), String> {
    let mut groups = liveness::session_groups(session, deadline)?;
    groups.sort_by_key(|group| *group == session);
    let mut errors = Vec::new();
    for group in groups {
        if Instant::now() >= deadline {
            return Err("gateway group retirement signal deadline".into());
        }
        if unsafe { libc::kill(-(group as libc::pid_t), libc::SIGKILL) } == -1 {
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                // A process group can disappear between enumeration and the
                // signal. It is already retired and needs no error receipt.
                Some(libc::ESRCH) => {}
                _ => errors.push(format!("kill gateway group {group}: {error}")),
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn still_owned(pid: u32) -> io::Result<()> {
    loop {
        let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
        if unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
            )
        } == 0
        {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
impl Drop for PinnedProcess {
    fn drop(&mut self) {
        if self.child.is_some() {
            if let Err(error) = self.retire(Duration::from_secs(10)) {
                tracing::error!(%error, "owned process group cleanup failed");
            }
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use std::process::Stdio;
    fn command(script: &str) -> Command {
        let mut cmd = Command::new("python3");
        cmd.arg("-c")
            .arg(script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd
    }
    #[test]
    fn invalid_budget_retains_owner_and_repeated_retirement_is_stable() {
        let mut process = PinnedProcess::spawn(command("import time;time.sleep(120)")).unwrap();
        let group = process.child.as_ref().unwrap().id();
        assert!(process.retire(Duration::ZERO).is_err());
        assert!(has_live_group(group, Instant::now() + Duration::from_secs(3)).unwrap());
        assert_eq!(process.retire(Duration::from_secs(5)), Ok(()));
        assert_eq!(process.retire(Duration::ZERO), Ok(()));
        assert!(!has_live_group(group, Instant::now() + Duration::from_secs(3)).unwrap());
    }
    fn wait_for_unreaped_exit(group: u32, until: Instant) {
        loop {
            let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
            assert_eq!(
                unsafe {
                    libc::waitid(
                        libc::P_PID,
                        group,
                        info.as_mut_ptr(),
                        libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
                    )
                },
                0
            );
            if unsafe { info.assume_init().si_pid() } != 0 {
                break;
            }
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn retirement_observation_timeout_preserves_retry_after_guardian_exit() {
        let mut process = PinnedProcess::spawn(command("pass")).unwrap();
        let group = process.child.as_ref().unwrap().id();
        wait_for_unreaped_exit(group, Instant::now() + Duration::from_secs(5));
        let error = process.retire(Duration::from_nanos(1)).unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert_eq!(process.retire(Duration::from_secs(5)), Ok(()));
        assert_eq!(process.retire(Duration::ZERO), Ok(()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retirement_includes_listener_after_main_thread_exit() {
        use std::net::TcpListener;
        let dir = tempfile::tempdir().unwrap();
        let record = dir.path().join("port");
        let mut cmd = command(
            r#"import ctypes, os, socket, sys, threading, time
from pathlib import Path
def serve():
    listener = socket.socket()
    listener.bind(('127.0.0.1', 0))
    listener.listen()
    path = Path(sys.argv[1])
    tmp = path.with_suffix('.tmp')
    tmp.write_text(str(listener.getsockname()[1]))
    tmp.replace(path)
    time.sleep(15)
    os._exit(1)
threading.Thread(target=serve).start()
ctypes.CDLL(None).pthread_exit(None)
"#,
        );
        cmd.arg(&record);
        let mut process = PinnedProcess::spawn(cmd).unwrap();
        let group = process.child.as_ref().unwrap().id();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !record.exists()
            || !std::fs::read_to_string(format!("/proc/{group}/status"))
                .unwrap()
                .lines()
                .any(|line| line.starts_with("State:\tZ"))
        {
            assert!(Instant::now() < deadline, "main thread did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
        let port = std::fs::read_to_string(record)
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let address = ("127.0.0.1", port);
        assert_eq!(
            TcpListener::bind(address).unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );
        assert!(has_live_group(group, deadline).unwrap());
        let groups = liveness::session_groups(group, deadline).unwrap();
        let result = process.retire(Duration::from_secs(2));
        if let Some(child) = process.child.as_mut() {
            // Bound cleanup even if the regression leaves the worker running.
            let _ = child.kill();
        }
        assert!(
            groups.contains(&group),
            "live listener absent from session groups"
        );
        assert_eq!(result, Ok(()));
        TcpListener::bind(address).expect("retired listener still owns its port");
    }

    #[test]
    fn dead_unreaped_leader_keeps_descendants_owned() {
        let dir = tempfile::tempdir().unwrap();
        let record = dir.path().join("ready");
        let mut cmd = command(
            "import subprocess,sys;from pathlib import Path;p=subprocess.Popen([sys.executable,'-c','import time;time.sleep(120)']);Path(sys.argv[1]).write_text(str(p.pid))",
        );
        cmd.arg(&record);
        let mut process = PinnedProcess::spawn(cmd).unwrap();
        let group = process.child.as_ref().unwrap().id();
        let until = Instant::now() + Duration::from_secs(5);
        while !record.exists() {
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        }
        wait_for_unreaped_exit(group, until);
        assert!(has_live_group(group, until).unwrap());
        assert_eq!(process.retire(Duration::from_secs(5)), Ok(()));
        assert!(!has_live_group(group, Instant::now() + Duration::from_secs(3)).unwrap());
    }
    #[test]
    fn lost_child_ownership_returns_stable_error_and_preserves_other_group() {
        let mut sentinel = PinnedProcess::spawn(command("import time;time.sleep(120)")).unwrap();
        let other = sentinel.child.as_ref().unwrap().id();
        let mut process = PinnedProcess::spawn(command("pass")).unwrap();
        // Model an unsupported external reaper. The public API never exposes Child.
        process.child.as_mut().unwrap().wait().unwrap();
        let result = process.retire(Duration::from_secs(5));
        assert!(result
            .as_ref()
            .unwrap_err()
            .contains("identity no longer owned"));
        assert_eq!(process.retire(Duration::from_secs(5)), result);
        assert!(has_live_group(other, Instant::now() + Duration::from_secs(3)).unwrap());
        sentinel.retire(Duration::from_secs(5)).unwrap();
    }
    #[test]
    fn retirement_waits_for_worker_in_a_separate_group_within_session() {
        let directory = tempfile::tempdir().unwrap();
        let record = directory.path().join("worker.json");
        let script = r#"import os,sys,subprocess,time
worker = r'''import os,sys,socket,time,json
from pathlib import Path
os.setpgrp()
s=socket.socket();s.bind(('127.0.0.1',0));s.listen()
record=Path(sys.argv[1]);temporary=record.with_suffix('.tmp');temporary.write_text(json.dumps({'pid':os.getpid(),'port':s.getsockname()[1]}));temporary.replace(record)
# Keep serving if the leader alone is retired. Bound the fixture on a test failure.
time.sleep(20)
'''
subprocess.Popen([sys.executable,'-c',worker,sys.argv[1]])
while True:time.sleep(.1)
"#;
        let mut cmd = command(script);
        cmd.arg(&record);
        let mut process = PinnedProcess::spawn(cmd).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !record.exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(record).unwrap()).unwrap();
        let port = value["port"].as_u64().unwrap() as u16;
        assert!(std::net::TcpListener::bind(("127.0.0.1", port)).is_err());
        let guardian = process.child.as_ref().unwrap().id();
        let groups = liveness::session_groups(guardian, deadline).unwrap();
        assert!(groups.contains(&guardian), "missing guardian group");
        assert!(
            groups.contains(&(value["pid"].as_u64().unwrap() as u32)),
            "missing worker group"
        );
        assert_eq!(process.retire(Duration::from_secs(5)), Ok(()));
        assert!(
            std::net::TcpListener::bind(("127.0.0.1", port)).is_ok(),
            "retirement returned while worker still listened"
        );
    }
    #[test]
    fn drop_retires_owned_group() {
        let process = PinnedProcess::spawn(command("import time;time.sleep(120)")).unwrap();
        let group = process.child.as_ref().unwrap().id();
        drop(process);
        assert!(!has_live_group(group, Instant::now() + Duration::from_secs(3)).unwrap());
    }
}

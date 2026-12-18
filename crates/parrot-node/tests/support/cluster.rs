// SPDX-License-Identifier: AGPL-3.0-only
use std::{
    fs::{File, OpenOptions},
    net::TcpListener,
    ops::RangeInclusive,
    os::fd::AsRawFd,
    path::Path,
    sync::{
        atomic::{AtomicU32, Ordering},
        Mutex, OnceLock,
    },
};
use tokio::process::Command;

pub(crate) fn automatic_port_ranges() -> Vec<RangeInclusive<u16>> {
    #[cfg(target_os = "linux")]
    let values = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .expect("read the kernel automatic TCP port range");
    #[cfg(not(target_os = "linux"))]
    let values = {
        let output = std::process::Command::new("sysctl")
            .args([
                "-n",
                "net.inet.ip.portrange.first",
                "net.inet.ip.portrange.last",
                "net.inet.ip.portrange.hifirst",
                "net.inet.ip.portrange.hilast",
                "net.inet.ip.portrange.lowfirst",
                "net.inet.ip.portrange.lowlast",
            ])
            .output()
            .expect("query automatic TCP port ranges");
        assert!(
            output.status.success(),
            "query automatic TCP port ranges: {output:?}"
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let values: Vec<u16> = values
        .split_whitespace()
        .map(|value| value.parse().unwrap())
        .collect();
    let (pairs, remainder) = values.as_chunks::<2>();
    assert!(!pairs.is_empty() && remainder.is_empty());
    pairs
        .iter()
        .map(|pair| pair[0].min(pair[1])..=pair[0].max(pair[1]))
        .collect()
}

pub(crate) struct PortReservation(TcpListener);

impl PortReservation {
    pub(crate) fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        self.0.local_addr()
    }
}

#[cfg(target_os = "linux")]
impl Drop for PortReservation {
    fn drop(&mut self) {
        // A concurrent fork can hold a copy until exec, even with CLOEXEC.
        // On Linux shutdown unbinds the listener across all those copies.
        // SAFETY: self owns this socket until after Drop returns.
        let rc = unsafe { libc::shutdown(self.0.as_raw_fd(), libc::SHUT_RDWR) };
        if rc != 0 && !std::thread::panicking() {
            panic!("release cluster port: {}", std::io::Error::last_os_error());
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn handoff_releases_port_while_a_child_still_holds_the_listener() {
    let reservation = reserve_ports(1).pop().unwrap().unwrap();
    let addr = reservation.local_addr().unwrap();
    let inherited = reservation.0.try_clone().unwrap();
    assert_eq!(
        TcpListener::bind(addr).unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse
    );
    drop(reservation);
    let rebound = TcpListener::bind(addr).expect("child copy must not block the real node");
    drop(inherited);
    drop(rebound);
}

pub(crate) fn reserve_ports(count: usize) -> Vec<Option<PortReservation>> {
    static NEXT: AtomicU32 = AtomicU32::new(1024);
    static PORT_LOCKS: OnceLock<Mutex<Vec<File>>> = OnceLock::new();
    let automatic = automatic_port_ranges();
    (0..count)
        .map(|_| {
            loop {
                let port = u16::try_from(NEXT.fetch_add(1, Ordering::Relaxed))
                    .expect("no available cluster ports outside the kernel automatic ranges");
                if automatic.iter().any(|range| range.contains(&port)) {
                    continue;
                }
                let lock_dir = std::env::temp_dir().join("parrot-cluster-port-locks-v1");
                std::fs::create_dir_all(&lock_dir).expect("create cluster port lock directory");
                let lock = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(lock_dir.join(port.to_string()))
                    .expect("open cluster port lock");
                // Keep the lock beyond listener release so another test process
                // cannot reuse the port while this process still owns its cluster.
                let result = unsafe {
                    libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB)
                };
                if result != 0 {
                    continue;
                }
                // A released :0 reservation can immediately become another connection's
                // source port. Use distinct explicit ports outside the actual OS ranges.
                match TcpListener::bind(std::net::SocketAddr::from(([127, 0, 0, 1], port))) {
                    Ok(listener) => {
                        PORT_LOCKS
                            .get_or_init(|| Mutex::new(Vec::new()))
                            .lock()
                            .expect("cluster port lock registry is not poisoned")
                            .push(lock);
                        break Some(PortReservation(listener));
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
                        ) => {}
                    Err(error) => panic!("reserve cluster TCP port: {error}"),
                }
            }
        })
        .collect()
}

pub(crate) fn launch_command(config: &Path) -> Command {
    launch_binary(Path::new(env!("CARGO_BIN_EXE_parrot-node")), config)
}

pub(crate) fn launch_binary(binary: &Path, config: &Path) -> Command {
    let mut cmd = Command::new(binary);
    for (key, _) in std::env::vars_os().filter(|(k, _)| k.to_string_lossy().starts_with("PARROT_"))
    {
        cmd.env_remove(key);
    }
    cmd.env("PARROT_CONFIG", config)
        .env("PARROT_ACTORS", "echo")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true);
    cmd
}

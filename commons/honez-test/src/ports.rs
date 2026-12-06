//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! Ports for the listeners of the tests.
//!
//! A test that must know its port before it listens takes the port here. A port that this module
//! gives stays free for the test:
//!
//! * The port is out of the ephemeral ranges of Linux, macOS and Windows, so the system never
//!   gives it to a socket that asks for any port (a bind to port `0`, a connect).
//! * The process holds a lock on a file of the port until it exits. All the test processes of
//!   the host use the same files, so no other test process gets the port.
//! * No socket is bound to the port at the time of the call.
//!
//! Only a program that binds a fixed port of the test range can take the port from the test.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket},
    ops::Range,
    path::{Path, PathBuf},
    sync::Mutex,
};

use advisory_lock::{AdvisoryFileLock, FileLockMode};

/// The ports of the tests. The ephemeral ports start at 32768 on Linux, and at 49152 on macOS and
/// Windows.
const TEST_PORTS: Range<u16> = 20_000..30_000;

/// The directory of the lock files, one file for each port.
const LOCK_DIRECTORY: &str = "honez-test-ports";

/// The addresses on which a test listens: the loopback and the wildcard addresses.
const LISTEN_ADDRESSES: [IpAddr; 4] = [
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
    IpAddr::V6(Ipv6Addr::UNSPECIFIED),
];

/// The ports that this process holds.
struct HeldPorts {
    /// The count of the ports of [`TEST_PORTS`] that this process examined.
    examined: usize,
    /// The locked file of each held port. The system releases a lock when the process exits.
    locks: Vec<File>,
}

static HELD_PORTS: Mutex<HeldPorts> = Mutex::new(HeldPorts {
    examined: 0,
    locks: Vec::new(),
});

/// Returns a TCP port on which only the caller can listen, until the process exits.
pub fn get_free_tcp_port() -> u16 {
    hold_free_port()
}

/// Returns a UDP port on which only the caller can listen, until the process exits.
pub fn get_free_udp_port() -> u16 {
    hold_free_port()
}

/// Holds one more port of [`TEST_PORTS`], free for TCP and for UDP.
fn hold_free_port() -> u16 {
    let mut held = HELD_PORTS.lock().unwrap();
    let lock_directory = shared_lock_directory();
    let remaining = candidate_ports(std::process::id()).skip(held.examined);
    for port in remaining {
        held.examined += 1;
        if let Some(lock) = try_hold(port, &lock_directory) {
            held.locks.push(lock);
            return port;
        }
    }
    panic!(
        "No free port from {} to {}: other processes hold them, or this process examined all of them",
        TEST_PORTS.start,
        TEST_PORTS.end - 1
    );
}

/// Each port of [`TEST_PORTS`] one time. The first port is a function of the process, so that two
/// processes examine the same port only by chance.
fn candidate_ports(process_id: u32) -> impl Iterator<Item = u16> {
    // The multiplier (2^32 divided by the golden ratio) spreads process identifiers that follow
    // each other across the range.
    let first = process_id.wrapping_mul(2_654_435_769) as usize % TEST_PORTS.len();
    TEST_PORTS.cycle().skip(first).take(TEST_PORTS.len())
}

/// Locks the file of `port`, then checks that no socket is bound to `port`. The port is held for
/// as long as the returned file is open.
fn try_hold(port: u16, lock_directory: &Path) -> Option<File> {
    let lock = open_lock_file(&lock_directory.join(format!("{port}.lock")))?;
    if !lock_exclusively(&lock) || !is_unbound(port) {
        return None;
    }
    Some(lock)
}

/// Takes the exclusive lock of a lock file, if no other open file holds it. The trait is named
/// in full, because `File` has a method `try_lock` of its own since Rust 1.89.
fn lock_exclusively(lock: &File) -> bool {
    AdvisoryFileLock::try_lock(lock, FileLockMode::Exclusive).is_ok()
}

/// The directory of the lock files, which all the users of the host share.
fn shared_lock_directory() -> PathBuf {
    let directory = std::env::temp_dir().join(LOCK_DIRECTORY);
    fs::create_dir_all(&directory)
        .unwrap_or_else(|error| panic!("Cannot create {}: {error}", directory.display()));
    #[cfg(unix)]
    share(&directory);
    directory
}

/// Gives `directory` the mode of a shared temporary directory. Each user of the host can add a
/// lock file, and the sticky bit keeps a user from removing the lock file of another user, which a
/// process of that user can hold.
///
/// Only the owner of the directory can change its mode: when this user is not the owner, the owner
/// already set it. The mode changes only on the directory at the path. The open directory must be
/// the inode that the path names without a symbolic link, so the target of a link that another
/// user put at the path, or puts there during the call, keeps its mode.
#[cfg(unix)]
fn share(directory: &Path) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let Ok(opened) = File::open(directory) else {
        return;
    };
    let (Ok(opened_metadata), Ok(path_metadata)) =
        (opened.metadata(), fs::symlink_metadata(directory))
    else {
        return;
    };
    let is_the_directory_at_the_path = path_metadata.is_dir()
        && (opened_metadata.dev(), opened_metadata.ino())
            == (path_metadata.dev(), path_metadata.ino());
    if is_the_directory_at_the_path {
        let _ = opened.set_permissions(fs::Permissions::from_mode(0o1777));
    }
}

/// Opens the lock file of a port. A lock needs no write access, so a file that another user owns
/// opens for read.
fn open_lock_file(path: &Path) -> Option<File> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .or_else(|_| File::open(path))
        .ok()
}

/// Tells whether no socket is bound to `port`, for TCP and for UDP, on each listen address.
fn is_unbound(port: u16) -> bool {
    LISTEN_ADDRESSES.iter().all(|address| {
        let address = SocketAddr::new(*address, port);
        !is_taken(TcpListener::bind(address)) && !is_taken(UdpSocket::bind(address))
    })
}

/// Tells whether a bind failed because the port is not available. Windows refuses a port of an
/// excluded range with a permission error. A bind that fails with another error shows a host
/// without the address family, on which no socket holds the port.
fn is_taken<Socket>(bound: io::Result<Socket>) -> bool {
    matches!(
        bound.map_err(|error| error.kind()),
        Err(ErrorKind::AddrInUse | ErrorKind::PermissionDenied)
    )
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        io::{BufRead, BufReader, Read},
        process::{Child, Command, Stdio},
    };

    use super::*;

    /// The variable that gives the directory of the lock files to a child process.
    const CHILD_LOCK_DIRECTORY: &str = "HONEZ_TEST_CHILD_LOCK_DIRECTORY";
    /// The variable that gives the ports to examine to a child process, separated by commas.
    const CHILD_PORTS: &str = "HONEZ_TEST_CHILD_PORTS";
    /// The mark before each port that a child process holds.
    const CHILD_HELD_PORT: &str = "held-port:";
    /// The mark after the last port that a child process holds.
    const CHILD_END_OF_PORTS: &str = "end-of-held-ports";
    const CHILD_COUNT: usize = 4;
    const CHILD_PORT_COUNT: usize = 3;

    /// A directory of lock files that only one test uses, so the test controls each lock in it.
    struct PrivateLockDirectory(PathBuf);

    impl PrivateLockDirectory {
        fn new(test: &str) -> Self {
            let directory = std::env::temp_dir()
                .join(format!("{LOCK_DIRECTORY}-{test}-{}", std::process::id()));
            fs::create_dir_all(&directory).unwrap();
            Self(directory)
        }
    }

    impl Drop for PrivateLockDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// The first port of `candidates` that `try_hold` gives, with its lock.
    fn hold_first(candidates: &[u16], lock_directory: &Path) -> Option<(u16, File)> {
        candidates
            .iter()
            .find_map(|port| try_hold(*port, lock_directory).map(|lock| (*port, lock)))
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;

        fs::metadata(path).unwrap().permissions().mode() & 0o7777
    }

    #[cfg(unix)]
    #[test]
    fn the_shared_directory_is_writable_by_each_user_with_the_sticky_bit() {
        let directory = PrivateLockDirectory::new("shared");

        share(&directory.0);

        assert_eq!(mode_of(&directory.0), 0o1777);
    }

    #[cfg(unix)]
    #[test]
    fn the_target_of_a_symbolic_link_at_the_path_keeps_its_mode() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let directory = PrivateLockDirectory::new("link");
        let target = directory.0.join("target");
        let link = directory.0.join("link");
        fs::create_dir(&target).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o700)).unwrap();
        symlink(&target, &link).unwrap();

        share(&link);

        assert_eq!(mode_of(&target), 0o700);
    }

    #[test]
    fn each_call_gives_another_port_of_the_test_range() {
        let ports: Vec<u16> = (0..4)
            .flat_map(|_| [get_free_tcp_port(), get_free_udp_port()])
            .collect();

        assert_eq!(ports.iter().collect::<HashSet<_>>().len(), ports.len());
        assert!(ports.iter().all(|port| TEST_PORTS.contains(port)));
    }

    #[test]
    fn the_candidates_are_each_port_of_the_test_range_one_time() {
        for process_id in [0, 1, 4_194_304, u32::MAX] {
            let candidates: Vec<u16> = candidate_ports(process_id).collect();

            assert_eq!(candidates.len(), TEST_PORTS.len());
            assert_eq!(
                candidates.iter().collect::<HashSet<_>>().len(),
                TEST_PORTS.len()
            );
            assert!(candidates.iter().all(|port| TEST_PORTS.contains(port)));
        }
    }

    #[test]
    fn two_processes_start_at_different_candidates() {
        let first_candidates: HashSet<u16> = (1000..1016)
            .map(|process_id| candidate_ports(process_id).next().unwrap())
            .collect();

        assert_eq!(first_candidates.len(), 16);
    }

    #[test]
    fn a_port_that_another_holder_locked_is_not_given() {
        let lock_directory = PrivateLockDirectory::new("locked");
        let (locked, free) = (get_free_tcp_port(), get_free_tcp_port());
        let lock_of_another_holder =
            open_lock_file(&lock_directory.0.join(format!("{locked}.lock")))
                .expect("the lock file opens");
        assert!(lock_exclusively(&lock_of_another_holder));

        let (given, _lock) = hold_first(&[locked, free], &lock_directory.0).unwrap();

        assert_eq!(given, free);
    }

    #[test]
    fn a_port_is_held_until_its_lock_file_closes() {
        let lock_directory = PrivateLockDirectory::new("held");
        let port = get_free_tcp_port();

        let (_, lock) = hold_first(&[port], &lock_directory.0).unwrap();
        assert!(hold_first(&[port], &lock_directory.0).is_none());

        drop(lock);
        assert!(hold_first(&[port], &lock_directory.0).is_some());
    }

    /// A child process of `processes_that_examine_the_same_ports_hold_different_ports`. It holds
    /// the first ports that it can of the ports of the parent, in the same order as each child,
    /// tells them, and holds them until its standard input closes.
    #[test]
    #[ignore = "runs only as a child process of another test"]
    fn child_holds_ports_until_its_input_closes() {
        // A run of the ignored tests starts this test with no parent: it has no port to hold.
        let (Some(lock_directory), Ok(ports)) = (
            std::env::var_os(CHILD_LOCK_DIRECTORY).map(PathBuf::from),
            std::env::var(CHILD_PORTS),
        ) else {
            return;
        };
        let held: Vec<(u16, File)> = ports
            .split(',')
            .map(|port| port.parse().unwrap())
            .filter_map(|port| try_hold(port, &lock_directory).map(|lock| (port, lock)))
            .take(CHILD_PORT_COUNT)
            .collect();
        for (port, _lock) in &held {
            println!("{CHILD_HELD_PORT}{port}");
        }
        println!("{CHILD_END_OF_PORTS}");

        io::stdin().read_to_end(&mut Vec::new()).unwrap();
    }

    fn spawn_child(lock_directory: &Path, ports: &str) -> Child {
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ports::tests::child_holds_ports_until_its_input_closes",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD_LOCK_DIRECTORY, lock_directory)
            .env(CHILD_PORTS, ports)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Reads the ports that a child process holds. The child holds them after the return.
    ///
    /// When libtest runs one test at a time, it writes `test <name> ... ` before the output of the
    /// test, on the line of the first mark. So a mark can be at each position of its line.
    fn read_held_ports(child: &mut Child) -> Vec<u16> {
        BufReader::new(child.stdout.as_mut().unwrap())
            .lines()
            .map(|line| line.unwrap())
            .take_while(|line| !line.contains(CHILD_END_OF_PORTS))
            .filter_map(|line| line.split_once(CHILD_HELD_PORT)?.1.parse().ok())
            .collect()
    }

    #[test]
    fn processes_that_examine_the_same_ports_hold_different_ports() {
        let lock_directory = PrivateLockDirectory::new("processes");
        // This process holds the ports in the shared directory, so the checks of the children
        // bind no port that another test process holds.
        let ports: Vec<u16> = (0..CHILD_COUNT * CHILD_PORT_COUNT)
            .map(|_| get_free_tcp_port())
            .collect();
        let ports_of_children = ports.iter().map(u16::to_string).collect::<Vec<_>>();
        let mut children: Vec<Child> = (0..CHILD_COUNT)
            .map(|_| spawn_child(&lock_directory.0, &ports_of_children.join(",")))
            .collect();

        let held: Vec<u16> = children.iter_mut().flat_map(read_held_ports).collect();

        // Each port goes to one child, and each child holds its share.
        assert_eq!(held.len(), ports.len());
        assert_eq!(
            held.iter().collect::<HashSet<_>>(),
            ports.iter().collect::<HashSet<_>>()
        );
        for mut child in children {
            drop(child.stdin.take());
            assert!(child.wait().unwrap().success());
        }
    }

    /// Binds `address` with `bind`, and checks that `try_hold` then refuses the port. Returns
    /// `false` when the host cannot bind the address.
    fn refuses_a_port_bound_with<Socket>(
        test: &str,
        address: IpAddr,
        bind: impl Fn(SocketAddr) -> io::Result<Socket>,
    ) -> bool {
        let lock_directory = PrivateLockDirectory::new(test);
        let (bound, free) = (get_free_tcp_port(), get_free_tcp_port());
        let Ok(_socket) = bind(SocketAddr::new(address, bound)) else {
            return false;
        };

        let (given, _lock) = hold_first(&[bound, free], &lock_directory.0).unwrap();

        assert_eq!(given, free, "{address} is bound to the port {bound}");
        true
    }

    #[test]
    fn a_port_with_a_tcp_listener_is_not_given() {
        let checked: Vec<IpAddr> = LISTEN_ADDRESSES
            .into_iter()
            .filter(|address| refuses_a_port_bound_with("tcp", *address, TcpListener::bind))
            .collect();

        assert!(checked.contains(&IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn a_port_with_a_udp_socket_is_not_given() {
        let checked: Vec<IpAddr> = LISTEN_ADDRESSES
            .into_iter()
            .filter(|address| refuses_a_port_bound_with("udp", *address, UdpSocket::bind))
            .collect();

        assert!(checked.contains(&IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn only_an_unavailable_port_counts_as_taken() {
        let failed = |kind: ErrorKind| Err::<(), _>(io::Error::from(kind));

        assert!(is_taken(failed(ErrorKind::AddrInUse)));
        assert!(is_taken(failed(ErrorKind::PermissionDenied)));
        assert!(!is_taken(failed(ErrorKind::AddrNotAvailable)));
        assert!(!is_taken(failed(ErrorKind::Unsupported)));
        assert!(!is_taken(Ok(())));
    }
}

// SPDX-License-Identifier: AGPL-3.0-only
//! Built twice against pinned historical and current parrot-remote libraries.
use parrot_remote::{
    raft::{ManualClock, Role},
    roles::directory::{
        directory_command_digest, DirCmd, DirQuery, DirectoryRequestStatus as Status,
        DurableDirectory,
    },
};
use std::{collections::BTreeMap, env, path::Path, sync::Arc};

fn put(n: u64) -> DirCmd {
    DirCmd::Upsert {
        node: format!("worker-{n}"),
        endpoints: vec![format!("mem://endpoint-{n}")],
    }
}

fn verify(dir: &mut DurableDirectory, n: u64) {
    let request = format!("write-{n}");
    let entry = dir
        .query_local(&DirQuery::Resolve {
            prefix_or_node: format!("worker-{n}"),
        })
        .unwrap()
        .expect("missing historical directory entry");
    assert_eq!(entry.endpoints, [format!("mem://endpoint-{n}")]);
    assert_eq!(entry.version, n);
    let status = dir.submit_request("client", &request, &put(n)).unwrap();
    assert_eq!(
        status,
        Status::Applied {
            index: n,
            term: if n == 3 { 2 } else { 1 },
            revision: n
        }
    );
    assert_eq!(
        dir.submit_request("client", &request, &put(99)).unwrap(),
        Status::Conflict
    );
}

fn elect(dir: &mut DurableDirectory, clock: &ManualClock) {
    clock.advance(2000);
    dir.tick().unwrap();
    assert_eq!(dir.role(), Role::Leader);
}

const VOTERS: [&str; 3] = ["a", "b", "c"];
type Replicas = BTreeMap<&'static str, DurableDirectory>;

fn replica(path: &Path, id: &str, clock: &Arc<ManualClock>) -> DurableDirectory {
    let voters = VOTERS.map(String::from).to_vec();
    #[cfg(old_directory)]
    let result = DurableDirectory::open(path.join(id), "upgrade", id, voters, clock.clone());
    #[cfg(not(old_directory))]
    let result = DurableDirectory::open_reconfigurable(
        path.join(id),
        "upgrade",
        id,
        voters.clone(),
        voters,
        clock.clone(),
    );
    result.unwrap()
}

fn deliver(nodes: &mut Replicas) {
    for _ in 0..50 {
        let mut batch = Vec::new();
        for (&id, node) in nodes.iter_mut() {
            for (to, rpc) in node.outbox().unwrap() {
                batch.push((id, to, rpc));
            }
        }
        if batch.is_empty() {
            return;
        }
        for (from, to, rpc) in batch {
            if let Some(peer) = nodes.get_mut(to.as_str()) {
                peer.step(from.to_owned(), rpc).unwrap();
            } else {
                assert_eq!(to, "a", "only the former leader can be offline");
            }
        }
    }
    panic!("replication did not settle");
}

fn campaign(nodes: &mut Replicas, id: &str, clock: &ManualClock) {
    clock.advance(2000);
    nodes.get_mut(id).unwrap().tick().unwrap();
    assert_ne!(nodes[id].role(), Role::Leader);
    deliver(nodes);
    assert_eq!(nodes[id].role(), Role::Leader);
}

fn replicate(nodes: &mut Replicas, id: &str, n: u64) {
    let leader = nodes.get_mut(id).unwrap();
    let status = leader
        .submit_request("client", &format!("write-{n}"), &put(n))
        .unwrap();
    assert_eq!(
        status,
        Status::Pending {
            index: n,
            term: leader.current_term()
        }
    );
    assert_eq!(leader.applied_index(), n - 1);
    deliver(nodes);
    for node in nodes.values_mut() {
        verify(node, n);
    }
}

fn check_replica(dir: &mut DurableDirectory, compact: bool, count: u64, pending: bool) {
    assert_eq!(dir.snapshot_index(), u64::from(compact));
    assert_eq!(dir.current_term(), count - 1);
    assert_eq!(dir.applied_index(), count);
    for n in 1..=count {
        verify(dir, n);
    }
    let tail = dir
        .request_status(
            "client",
            "abandoned",
            directory_command_digest(&put(99)).unwrap(),
        )
        .unwrap();
    assert_eq!(
        tail,
        if pending {
            Status::Pending { index: 3, term: 1 }
        } else {
            Status::Unknown
        }
    );
    assert!(dir
        .query_local(&DirQuery::Resolve {
            prefix_or_node: "worker-99".into()
        })
        .unwrap()
        .is_none());
    assert_eq!(dir.applied_index(), count);
    assert_eq!(dir.state_local().unwrap().version, count);
}

fn cluster(mode: &str, path: &Path, compact: bool) {
    let clock = Arc::new(ManualClock::new());
    let mut nodes: Replicas = VOTERS
        .into_iter()
        .filter(|&id| mode != "resume" || id != "a")
        .map(|id| (id, replica(path, id, &clock)))
        .collect();
    match mode {
        "seed" => {
            assert!(cfg!(old_directory));
            campaign(&mut nodes, "a", &clock);
            replicate(&mut nodes, "a", 1);
            if compact {
                for node in nodes.values_mut() {
                    assert_eq!(node.compact().unwrap(), 1);
                }
            }
            replicate(&mut nodes, "a", 2);
            // Stop before delivering this proposal to either follower.
            let tail = nodes
                .get_mut("a")
                .unwrap()
                .submit_request("client", "abandoned", &put(99))
                .unwrap();
            assert_eq!(tail, Status::Pending { index: 3, term: 1 });
        }
        "resume" => {
            for node in nodes.values_mut() {
                check_replica(node, compact, 2, false);
            }
            campaign(&mut nodes, "b", &clock);
            replicate(&mut nodes, "b", 3);
            // Open a only after b and c have committed a different entry at index 3.
            let mut a = replica(path, "a", &clock);
            check_replica(&mut a, compact, 2, true);
            nodes.insert("a", a);
            clock.advance(200);
            nodes.get_mut("b").unwrap().tick().unwrap();
            deliver(&mut nodes);
        }
        "inspect" | "reopen" => (),
        _ => panic!("unknown cluster operation"),
    }
    let count = if matches!(mode, "seed" | "inspect") {
        2
    } else {
        3
    };
    for id in VOTERS {
        check_replica(
            nodes.get_mut(id).unwrap(),
            compact,
            count,
            id == "a" && count == 2,
        );
    }
    let version = if cfg!(old_directory) {
        "old"
    } else {
        "current"
    };
    println!("{version} cluster {mode} revision={count} replicas=3");
}

fn main() {
    let args: Vec<_> = env::args_os().collect();
    assert_eq!(args.len(), 4);
    let mode = args[1].to_str().unwrap();
    let path = Path::new(&args[2]);
    let compact = match args[3].to_str().unwrap() {
        "snapshot" => true,
        "journal" => false,
        _ => panic!("unknown fixture"),
    };
    if let Some(operation) = mode.strip_prefix("cluster-") {
        return cluster(operation, path, compact);
    }
    let clock = Arc::new(ManualClock::new());
    #[cfg(old_directory)]
    let mut dir = {
        let result = DurableDirectory::open(path, "upgrade", "voter", vec![], clock.clone());
        if mode == "reject" {
            let error = result.err().expect("old code accepted a migrated replica");
            assert!(
                error
                    .to_string()
                    .contains("corrupt snapshot or journal magic"),
                "{error}"
            );
            println!("old reader rejected PRAFT04");
            return;
        }
        result.unwrap()
    };
    #[cfg(not(old_directory))]
    let mut dir = DurableDirectory::open_reconfigurable(
        path,
        "upgrade",
        "voter",
        vec!["voter".into()],
        vec!["voter".into(), "standby".into()],
        clock.clone(),
    )
    .unwrap();
    if mode == "seed" {
        assert!(cfg!(old_directory));
        elect(&mut dir, &clock);
        for n in 1..=2 {
            let id = format!("write-{n}");
            dir.submit_request("client", &id, &put(n)).unwrap();
            if compact && n == 1 {
                assert_eq!(dir.compact().unwrap(), 1);
            }
        }
    }
    assert_eq!(dir.snapshot_index(), u64::from(compact));
    let count = if mode == "reopen" { 3 } else { 2 };
    assert_eq!(dir.current_term(), count - 1);
    assert_eq!(dir.applied_index(), count);
    for n in 1..=count {
        verify(&mut dir, n);
    }
    assert_eq!(dir.applied_index(), count);
    assert_eq!(dir.state_local().unwrap().version, count);
    match mode {
        "seed" | "inspect" | "reopen" => (),
        "resume" => {
            elect(&mut dir, &clock);
            let next = dir.submit_request("client", "write-3", &put(3)).unwrap();
            assert!(
                matches!(
                    next,
                    Status::Applied {
                        revision: 3,
                        term: 2,
                        ..
                    }
                ),
                "{next:?}"
            );
            assert_eq!(dir.state_local().unwrap().version, 3);
        }
        _ => panic!("unknown operation"),
    }
    let version = if cfg!(old_directory) {
        "old"
    } else {
        "current"
    };
    println!(
        "{version} {mode} revision={}",
        dir.state_local().unwrap().version
    );
}

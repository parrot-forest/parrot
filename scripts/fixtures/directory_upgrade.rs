// SPDX-License-Identifier: AGPL-3.0-only
//! Built twice against pinned historical and current parrot-remote libraries.
use parrot_remote::{
    raft::{ManualClock, Role},
    roles::directory::{DirCmd, DirQuery, DirectoryRequestStatus as Status, DurableDirectory},
};
use std::{env, path::Path, sync::Arc};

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

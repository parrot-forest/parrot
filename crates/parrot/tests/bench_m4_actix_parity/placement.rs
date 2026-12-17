// SPDX-License-Identifier: AGPL-3.0-only
//! Optional Linux-only placement. No commands run inside the timed loops.
use std::sync::{Arc, OnceLock};

pub(super) struct Slot {
    role: &'static str,
    cpu: u32,
    tid: OnceLock<u32>,
}

pub(super) type Slots = [Arc<Slot>; 3];

fn parse(value: &str) -> Option<[u32; 3]> {
    let mut fields = value.split(',');
    let mut cpus = [0; 3];
    for cpu in &mut cpus {
        *cpu = fields.next()?.parse().ok()?;
    }
    let [a, b, c] = cpus;
    (fields.next().is_none() && a != b && b != c && a != c).then_some(cpus)
}

pub(super) fn requested() -> Option<Slots> {
    let value = std::env::var_os("PARROT_M4_CPUS")?;
    assert_eq!(
        std::env::consts::OS,
        "linux",
        "PARROT_M4_CPUS requires Linux"
    );
    let cpus = value
        .to_str()
        .and_then(parse)
        .expect("PARROT_M4_CPUS requires three distinct CPUs: caller,pure,typed");
    let allowed = mask("thread-self");
    let siblings = cpus.map(|cpu| {
        assert!(
            contains(&allowed, cpu),
            "CPU {cpu} outside inherited mask {allowed}"
        );
        std::fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
        ))
        .expect("read Linux CPU topology")
    });
    assert!(
        siblings[0] != siblings[1] && siblings[1] != siblings[2] && siblings[0] != siblings[2],
        "PARROT_M4_CPUS requires three separate physical cores"
    );
    Some(std::array::from_fn(|i| {
        Arc::new(Slot {
            role: ["caller", "pure", "typed"][i],
            cpu: cpus[i],
            tid: OnceLock::new(),
        })
    }))
}

fn contains(mask: &str, cpu: u32) -> bool {
    mask.split(',').any(|part| {
        let (lo, hi) = part.split_once('-').unwrap_or((part, part));
        (lo.parse::<u32>().unwrap()..=hi.parse::<u32>().unwrap()).contains(&cpu)
    })
}

fn mask(task: &str) -> String {
    std::fs::read_to_string(format!("/proc/{task}/status"))
        .expect("read Linux task status")
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .expect("Linux task CPU mask")
        .trim()
        .to_owned()
}

impl Slot {
    pub(super) fn bind(&self) {
        let path = std::fs::read_link("/proc/thread-self").expect("identify current Linux thread");
        let tid: u32 = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.tid.set(tid).expect("bind each role once");
        let output = std::process::Command::new("taskset")
            .args(["-pc", &self.cpu.to_string(), &tid.to_string()])
            .output()
            .expect("taskset required by PARROT_M4_CPUS");
        assert!(
            output.status.success(),
            "taskset failed for {}: {}",
            self.role,
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(mask("thread-self"), self.cpu.to_string());
    }
}

pub(super) fn verify(slots: &Option<Slots>, phase: &str) {
    if let Some(slots) = slots {
        for slot in slots {
            let tid = slot.tid.get().expect("missing warmup");
            let cpu = mask(&format!("self/task/{tid}"));
            assert_eq!(cpu, slot.cpu.to_string(), "affinity drift on {}", slot.role);
            println!("placement={phase} role={} tid={tid} cpu={cpu}", slot.role);
        }
    }
}

#[test]
fn require_distinct_roles_within_the_original_mask() {
    assert_eq!(parse("7,2,3"), Some([7, 2, 3]));
    for bad in [
        "", "1,2", "0,2,4,6", "1,1,3", "2,1,2", "3,4,4", "1,-2,3", "1,2,x",
    ] {
        assert_eq!(parse(bad), None, "{bad}");
    }
    let cpus: Vec<_> = (0..12)
        .filter(|&cpu| contains("0,2-4,7,9-10", cpu))
        .collect();
    assert_eq!(cpus, [0, 2, 3, 4, 7, 9, 10]);
}

use parrot_agent::core::*;
use serde_json::Value;
use std::process::Command;

#[test]
fn cli_resumes_across_processes_without_repeating_the_approval_step() {
    let root = std::env::temp_dir().join(format!(
        "agent-cli-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let any =
        AgentSchema::from_scheme_datum("test", 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap();
    let node = |id: &str, kind| NodeDefinition {
        id: id.into(),
        kind,
        input_schema: any.clone(),
        output_schema: any.clone(),
        state_reads: vec![],
        state_writes: vec![],
        timeout_ms: None,
        metadata: [("builtin".into(), AgentValue::Text("identity".into()))].into(),
    };
    let graph = GraphDefinition {
        id: "approval".into(),
        version: 1,
        input_schema: any.clone(),
        state_schema: any.clone(),
        output_schema: any.clone(),
        nodes: vec![
            node("approve", NodeKind::HumanApproval),
            node("finish", NodeKind::Transform),
        ],
        edges: vec![EdgeDefinition {
            from: "approve".into(),
            to: "finish".into(),
            condition: EdgeCondition::Always,
        }],
        budgets: Default::default(),
        metadata: Default::default(),
    };
    std::fs::write(root.join("graph"), serde_json::to_vec(&graph).unwrap()).unwrap();
    std::fs::write(root.join("input"), "42").unwrap();
    let invoke = |command: &str, id: &str, extra: &[&str], ok| {
        let out = Command::new(env!("CARGO_BIN_EXE_parrot-agent"))
            .current_dir(&root)
            .args([command, "store", id])
            .args(extra)
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            ok,
            "{command} {}",
            String::from_utf8_lossy(&out.stderr)
        );
        if ok {
            serde_json::from_slice::<Value>(&out.stdout).unwrap()
        } else {
            Value::Null
        }
    };
    for id in ["one", "two"] {
        assert_eq!(
            invoke("start", id, &["graph", "input"], true)["status"],
            "Paused"
        );
        assert_eq!(invoke("inspect", id, &[], true)["next"], "finish");
    }
    assert_eq!(
        invoke("resume", "one", &["test-operator"], true)["status"],
        "Completed"
    );
    invoke("resume", "one", &["again"], false);
    let events = invoke("replay", "one", &[], true);
    assert_eq!(
        events
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e.get("NodeCompleted").is_some())
            .count(),
        2
    );
    assert!(events.to_string().contains("approved by test-operator"));
    assert_eq!(invoke("cancel", "two", &[], true)["status"], "Cancelled");
    invoke("resume", "two", &["again"], false);
    std::fs::remove_dir_all(root).unwrap();
}

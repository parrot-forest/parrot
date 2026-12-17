// SPDX-License-Identifier: AGPL-3.0-only
//! A RunningNode owns the process-wide NODE. Keep this scenario in its own executable.
use parrot_remote::durable::{InboxLimits, TransactionalInbox};
use std::time::Duration;

#[tokio::test]
async fn embedded_node_reports_second_inbox_failure_to_current_and_late_observers() {
    use parrot_node::{configuration::NodeSettings, runtime::RunningNode, HostOptions};
    use parrot_remote::durable::{DurableEnvelope, InboxError};
    let f = tempfile::tempdir().unwrap();
    let file = f.path().join("node.toml");
    std::fs::write(&file, "[remote.node]\nnode_id='store.test'\nscheme='mem'\n").unwrap();
    let settings = NodeSettings::from_environment(|key| match key {
        "PARROT_CONFIG" => Some(file.clone().into_os_string()),
        "PARROT_ACTORS" => Some("".into()),
        _ => None,
    })
    .unwrap();
    let mut owners = Vec::new();
    for name in ["one", "two"] {
        owners.push(
            TransactionalInbox::open(
                f.path().join(name),
                "store.test",
                &format!("/{name}"),
                bytes::Bytes::new(),
                InboxLimits::default(),
                |_, msg| Ok(msg.payload.clone()),
            )
            .await
            .unwrap(),
        );
    }
    let healthy = owners[0].handle();
    let failed = owners[1].handle();
    let node = RunningNode::start_with_inboxes(&settings, &HostOptions::default(), None, owners)
        .await
        .unwrap();
    let mut active = Box::pin(node.wait_inbox_failure());
    assert!(futures::poll!(&mut active).is_pending());
    std::fs::create_dir(f.path().join("two/inbox.next")).unwrap();
    let msg = DurableEnvelope {
        source: "orders.test".into(),
        session: "orders".into(),
        receiver: "store.test".into(),
        path: "/two".into(),
        sequence: 1,
        type_key: "bin:deploy::NInc#v1".into(),
        payload: bytes::Bytes::from_static(b"ok"),
    };
    assert!(matches!(
        failed.apply(msg.clone()).await,
        Err(InboxError::Storage(_))
    ));
    let error = tokio::time::timeout(Duration::from_secs(5), active)
        .await
        .unwrap()
        .to_string();
    assert!(
        error.contains("/two") && error.contains("inbox storage failed"),
        "{error}"
    );
    let late = tokio::time::timeout(Duration::from_secs(5), node.wait_inbox_failure())
        .await
        .unwrap();
    assert_eq!(late.to_string(), error);
    healthy
        .apply(DurableEnvelope {
            path: "/one".into(),
            ..msg
        })
        .await
        .unwrap();
    assert_eq!(healthy.snapshot().revision, 1);
    assert!(node
        .shutdown()
        .await
        .unwrap_err()
        .to_string()
        .contains("/two"));
    assert!(healthy.snapshot().closed && failed.snapshot().closed);
}

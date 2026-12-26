use super::*;
use parrot_agent_mcp::McpSession;
use parrot_decision_core::{DecisionOutcome, FactGateway, ProviderFactGateway};
use parrot_orchestration_durable::FileDurableServiceStore;
use parrot_orchestration_runtime::DurableNamespace;
use std::path::Path;
use std::time::Duration;

const ROOT: &str = "PARROT_MCP_FACT_TEST_ROOT";
const ENDPOINT: &str = "PARROT_MCP_FACT_TEST_ENDPOINT";
const PHASE: &str = "PARROT_MCP_FACT_TEST_PHASE";

async fn run_consumer(root: &Path, endpoint: &str, phase: &str) {
    let scope = DurableNamespace::new("decision", "test", "tenant-a", "run-1");
    let events = Arc::new(FileDurableServiceStore::new_scoped(root, &scope));
    let source = if phase == "offline" {
        McpFactProvider::new(
            Arc::new(tokio::sync::Mutex::new(McpSession::new(
                HttpTransport::new(endpoint, None).unwrap(),
            ))),
            "remote-mcp",
        )
    } else {
        provider(endpoint).await
    };
    let source = source
        .with_durable_recovery(
            events,
            scope,
            "customer_profile",
            "facts.read",
            "profile_status",
        )
        .unwrap();
    let gateway = ProviderFactGateway::new(Arc::new(source), ["facts.read".into()]);
    let mut request = fact_request();
    request.request_id = phase.to_owned();
    let result = gateway.fetch(request).await;
    match phase {
        "initial" => assert!(matches!(result, DecisionOutcome::Unknown(u) if u.retryable)),
        "recover" | "offline" => {
            let DecisionOutcome::Decided { result, .. } = result else {
                panic!("unexpected result: {result:?}")
            };
            assert_eq!(result.output, OrchestrationValue::Bytes(vec![0, 255, 1]));
            assert_eq!(result.explanation.policy_version, "profile-v3");
        }
        _ => panic!("invalid recovery phase"),
    }
}

async fn consumer(root: &Path, endpoint: &str, phase: &str) {
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "recovery::restart_queries_status_then_replays_offline",
                "--nocapture",
            ])
            .env(ROOT, root)
            .env(ENDPOINT, endpoint)
            .env(PHASE, phase)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.status.success(), "{phase}: {result:?}");
    assert!(String::from_utf8_lossy(&result.stdout).contains(&format!("FINISHED {phase}")));
}

#[tokio::test]
async fn restart_queries_status_then_replays_offline() {
    if let Some(root) = std::env::var_os(ROOT) {
        let phase = std::env::var(PHASE).unwrap();
        run_consumer(Path::new(&root), &std::env::var(ENDPOINT).unwrap(), &phase).await;
        println!("FINISHED {phase}");
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut operation = None;
        let mut tools = Vec::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            match read_http_json(&mut stream).await.unwrap() {
                McpRequest::Initialize {
                    protocol_version,
                    capabilities,
                } => {
                    send_response(
                        &mut stream,
                        McpResponse::Initialized {
                            protocol_version,
                            capabilities,
                        },
                    )
                    .await;
                }
                McpRequest::ToolsCall {
                    name,
                    arguments: AgentValue::Map(args),
                } => {
                    assert_eq!(args["tenant_id"], AgentValue::Text("tenant-a".into()));
                    assert_eq!(
                        args["original_request_id"],
                        AgentValue::Text("initial".into())
                    );
                    tools.push(name.clone());
                    if name == "customer_profile" {
                        assert!(operation.is_none(), "a lost reply caused re-execution");
                        operation = Some(args["operation_id"].clone());
                        // The target accepted the operation but the TCP response was lost.
                        continue;
                    }
                    assert_eq!(name, "profile_status");
                    assert_eq!(Some(&args["operation_id"]), operation.as_ref());
                    assert_eq!(args["request_id"], AgentValue::Text("recover".into()));
                    send_response(
                        &mut stream,
                        McpResponse::ToolResult {
                            content: vec![],
                            is_error: false,
                            structured: Some(AgentValue::Map(BTreeMap::from([
                                ("operation_id".into(), operation.unwrap()),
                                ("status".into(), AgentValue::Text("completed".into())),
                                ("value".into(), AgentValue::Bytes(vec![0, 255, 1])),
                                (
                                    "source_version".into(),
                                    AgentValue::Text("profile-v3".into()),
                                ),
                            ]))),
                        },
                    )
                    .await;
                    return tools;
                }
                _ => panic!("unexpected MCP request"),
            }
        }
    });
    consumer(root.path(), &endpoint, "initial").await;
    consumer(root.path(), &endpoint, "recover").await;
    let calls = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls, ["customer_profile", "profile_status"]);
    consumer(root.path(), &endpoint, "offline").await;
}

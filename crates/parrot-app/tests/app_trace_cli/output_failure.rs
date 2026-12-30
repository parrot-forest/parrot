// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::{
    io::{PipeWriter, Write},
    os::fd::AsRawFd,
};

pub(super) fn fill(writer: &mut PipeWriter) {
    // Called before spawn or while the writer in the child is behind a gate.
    let fd = writer.as_raw_fd();
    // SAFETY: writer owns fd and no other thread changes its flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(flags >= 0);
    let set_flags = |value: libc::c_int| {
        // SAFETY: fd is live and F_SETFL takes an integer argument.
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFL, value) }, 0);
    };
    set_flags(flags | libc::O_NONBLOCK);
    for bytes in [&[0u8; 4096][..], &[0u8][..]] {
        loop {
            match writer.write(bytes) {
                Ok(n) => assert_ne!(n, 0),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("{error}"),
            }
        }
    }
    set_flags(flags);
}

#[derive(Clone, Copy, Debug)]
enum Sink {
    Full,
    Closed,
    Writable,
}

fn cli(case: &Case, sink: Sink) -> (tokio::process::Command, Option<std::io::PipeReader>) {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_parrot-app"));
    cmd.env_remove("PARROT_CONFIG")
        .env_remove("PARROT_REPO_ROOT")
        .env("PARROT_APP_READY_FILE", case.path("ready"))
        .current_dir(case.dir.path())
        .stdout(std::fs::File::create(case.path("stdout.log")).unwrap())
        .kill_on_drop(true);
    let (reader, mut writer) = std::io::pipe().unwrap();
    let keep_open = match sink {
        Sink::Full => {
            fill(&mut writer);
            cmd.stderr(writer);
            Some(reader)
        }
        Sink::Closed => {
            cmd.stderr(writer);
            None
        }
        Sink::Writable => {
            cmd.stderr(std::fs::File::create(case.path("stderr.log")).unwrap());
            None
        }
    };
    (cmd, keep_open)
}

async fn exit(child: &mut tokio::process::Child, sink: Sink) -> i32 {
    let Ok(result) = tokio::time::timeout(Duration::from_secs(5), child.wait()).await else {
        child.kill().await.unwrap();
        panic!("CLI blocked writing to {sink:?} stderr");
    };
    result.unwrap().code().expect("CLI terminated by signal")
}

async fn usage(sink: Sink) {
    // Measure pipe handling separately from the first load of the native
    // and Wasm host executable on a busy runner.
    static LOADED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    LOADED
        .get_or_init(|| async {
            let case = Case::new("");
            let (mut cmd, _) = cli(&case, Sink::Writable);
            let status =
                tokio::time::timeout(Duration::from_secs(30), cmd.arg("invalid-command").status())
                    .await
                    .expect("CLI startup timed out with a writable diagnostic file")
                    .unwrap();
            assert_eq!(status.code(), Some(1));
            assert!(case
                .text("stderr.log")
                .starts_with("[app] usage: parrot-app "));
        })
        .await;
    let case = Case::new("");
    let (mut cmd, _reader) = cli(&case, sink);
    let mut child = cmd.arg("invalid-command").spawn().unwrap();
    assert_eq!(exit(&mut child, sink).await, 1);
    assert!(!case.path("ready").exists());
    assert!(case.text("stdout.log").is_empty());
    if matches!(sink, Sink::Writable) {
        let diagnostic = case.text("stderr.log");
        assert!(diagnostic.starts_with("[app] usage: parrot-app "));
        assert!(diagnostic.ends_with('\n'));
        assert_eq!(diagnostic.lines().count(), 1);
        assert_eq!(diagnostic.matches("[app]").count(), 1);
    }
}

#[tokio::test]
async fn writable_stderr_reports_usage_once() {
    usage(Sink::Writable).await;
}

#[tokio::test]
async fn closed_stderr_preserves_usage_exit() {
    usage(Sink::Closed).await;
}

#[tokio::test]
async fn full_stderr_preserves_usage_exit() {
    usage(Sink::Full).await;
}

#[cfg(feature = "wasm")]
mod host {
    use super::*;
    use parrot_api::address::ActorRefExt;
    use parrot_app::host::wasm::WasmAsk;
    use parrot_remote::frame::frame_type;
    async fn exercise(sink: Sink, trace: bool) {
        let case = Case::new("");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../parrot-wasm/tests/fixtures/trace-component.wasm")
            .canonicalize()
            .unwrap();
        let uri = url::Url::from_file_path(fixture).unwrap();
        let manifest=format!("name = 'trace-case'\nversion = '1.0.0'\n[[components]]\nname = 'guest'\nengine = 'parrot'\nartifact = {{ Wasm = {{ digest = '9f4e0c5c36b79319780ca715ea59848736b262e0934b2be21fa70b4f99507c21', uri = '{uri}' }} }}\n");
        std::fs::write(case.path("app.toml"), manifest).unwrap();
        let (mut cmd, _reader) = cli(&case, sink);
        cmd.args([
            "run",
            "--manifest",
            "app.toml",
            "--bind",
            "127.0.0.1:0",
            "--wasm-epoch-ticks",
            "1000",
        ]);
        let collector = Collector::new(200).await;
        if trace {
            cmd.args(["--trace-otlp", &collector.url, "--trace-allow-http"]);
        } else {
            cmd.args(["--record", "wire.jsonl"]);
        }
        let mut child = cmd.spawn().unwrap();
        let endpoint = case.ready(&mut child).await;
        assert!(endpoint
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback());
        let peer = client(&endpoint).await;
        let guest = peer.remote_ref("parrot://app-host/user/guest").unwrap();
        let payload = vec![0, 17, 255, 37];
        let reply = tokio::time::timeout(
            Duration::from_secs(5),
            guest.ask(WasmAsk {
                type_key: "echo".into(),
                payload: payload.clone(),
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply.0, payload);
        std::fs::write(case.path("echo.bin"), &reply.0).unwrap();
        peer.shutdown().await.unwrap();
        case.signal(&child);
        let code = exit(&mut child, sink).await;
        if trace {
            let spans = collector.spans(&case);
            assert_eq!(
                spans
                    .iter()
                    .filter(|s| s["name"] == "/user/guest"
                        && attribute(s, "parrot.span.kind") == "dynamic_handler"
                        && s["status"]["code"] == 1)
                    .count(),
                1,
                "{spans:?}"
            );
            for name in ["/application/startup", "/application/teardown"] {
                let found: Vec<_> = spans.iter().filter(|s| s["name"] == name).collect();
                assert_eq!(found.len(), 1, "{spans:?}");
                assert_eq!(found[0]["status"]["code"], 1);
            }
            if matches!(sink, Sink::Writable) {
                assert_eq!(case.receipt()["complete"], true);
                assert_eq!(case.receipt()["accepted_spans"], spans.len());
                assert_eq!(code, 0);
            } else {
                assert_eq!(code, 1, "missing terminal receipt");
            }
        } else {
            let capture = case.text("wire.jsonl");
            let rows: Vec<serde_json::Value> = capture
                .lines()
                .map(|s| serde_json::from_str(s).unwrap())
                .collect();
            let end = &rows.last().unwrap()["end"];
            let frames: Vec<_> = rows.iter().filter_map(|r| r.get("frame")).collect();
            assert_eq!(end["complete"], true);
            assert_eq!(end["stats"]["lost"], 0);
            assert_eq!(end["written"], frames.len());
            let requests: Vec<_> = frames
                .iter()
                .filter(|f| {
                    f["dir"] == "rx"
                        && f["frame_type"] == frame_type::ASK
                        && f["type_key"] == "bin:parrot.wasm.Ask#v1"
                        && f["path"] == "parrot://app-host/user/guest"
                })
                .collect();
            assert_eq!(requests.len(), 1, "{frames:?}");
            let cid = requests[0]["cid"].as_u64().unwrap();
            assert_ne!(cid, 0);
            assert_eq!(
                frames
                    .iter()
                    .filter(|f| f["dir"] == "tx"
                        && f["cid"] == cid
                        && f["frame_type"] == frame_type::REPLY
                        && f["type_key"] == "bin:parrot.wasm.Reply#v1"
                        && f["path"] == "parrot://trace-client/_remote/reply"
                        && f["seq"].as_u64().unwrap() > requests[0]["seq"].as_u64().unwrap())
                    .count(),
                1,
                "{frames:?}"
            );
            assert_eq!(code, 0, "the recording was successfully finalized");
        }
    }

    #[tokio::test]
    async fn closed_stderr_preserves_recording() {
        exercise(Sink::Closed, false).await;
    }
    #[tokio::test]
    async fn full_stderr_preserves_recording() {
        exercise(Sink::Full, false).await;
    }
    #[tokio::test]
    async fn closed_stderr_reports_missing_trace_receipt() {
        exercise(Sink::Closed, true).await;
    }
    #[tokio::test]
    async fn full_stderr_reports_missing_trace_receipt() {
        exercise(Sink::Full, true).await;
    }
    #[tokio::test]
    async fn writable_stderr_delivers_trace_receipt() {
        exercise(Sink::Writable, true).await;
    }
}

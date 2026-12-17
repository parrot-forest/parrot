#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise isolated Cargo feature resolution and diagnostics for method actors."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CODE = """#![allow(dead_code)]
use bird::{actor, api::types::ActorResult};
enum Cmd { Add(u32), Read }
struct Count;
#[actor(message = Cmd, state = u32)]
impl Count {
    fn pre_start(&self) -> ActorResult<u32> { Ok(0) }
    #[tell(Cmd::Add(n))]
    fn add(&self, n:u32, state:&mut u32) { *state += n; }
    #[ask(Cmd::Read)]
    async fn read(&self, state:&u32) -> u32 { *state }
}
"""
RUNTIME = """
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn counter() {
    let system = bird::thread::ThreadActorSystem::try_shared(Default::default()).unwrap();
    let result = async {
        let raw = system.spawn_typed::<_,CountRequest>(CountManaged::from(Count),"/test").await?;
        let client = CountRef(raw);
        client.add(2).await?;
        let first = client.read().await?;
        client.add(3).await?;
        let second = client.read().await?;
        client.0.stop().await?;
        Ok::<_,bird::api::errors::ActorError>((first,second))
    }.await;
    system.shutdown_internal().await.unwrap();
    assert_eq!(result.unwrap(),(2,5));
}
"""
SHARED = """
mod next {
    use super::{actor,ActorResult};
    struct Worker;
    #[actor(message = super::Cmd, state = (), prefix = Second, vis = pub(super))]
    impl Worker {
        fn pre_start(&self) -> ActorResult<()> { Ok(()) }
        #[tell(super::Cmd::Add(n))]
        fn send(&self, n:u32) { let _ = n; }
        #[ask(super::Cmd::Read)]
        fn text(&self) -> String { String::new() }
    }
}
async fn clients(a:CountRef, b:next::SecondRef) -> ActorResult<()> {
    let _:u32 = a.read().await?;
    let _:String = b.text().await?;
    Ok(())
}
"""
WIRE = """
#[derive(bird::Message, bird::RemoteMessage, serde::Serialize, serde::Deserialize)]
#[remote(key = "bin:client.existing.v1")]
#[message(result = "()")]
struct Legacy;
#[test]
fn existing_key() {
    assert_eq!(<Legacy as bird::api::message::RemoteMessage>::TYPE_KEY,"bin:client.existing.v1");
}
"""


def probe(base, name, source, expected="", features=True, plain=False, extra=""):
    directory = base / name
    (directory / "src").mkdir(parents=True)
    key = "parrot-actor" if plain else "bird"
    package = "" if plain else 'package = "parrot-actor", '
    flags = ', features = ["actor-macros"]' if features else ""
    manifest = f"""[package]
name = "method-probe"
version = "0.0.0"
edition = "2024"
[workspace]
[dependencies]
{key} = {{ {package}path = "{ROOT}/crates/parrot"{flags} }}
{extra}
"""
    if plain:
        source = source.replace("bird::", "parrot::")
    (directory / "Cargo.toml").write_text(manifest)
    (directory / "src/lib.rs").write_text(source)
    subprocess.run(["cargo", "generate-lockfile", "--quiet", "--offline"], cwd=directory, check=True)
    execute = name in {"wire", "counter"}
    command = ["cargo", "test", "--lib"] if execute else ["cargo", "check"]
    result = subprocess.run([*command, "--offline", "--locked", "--message-format=json"],
                            cwd=directory, capture_output=True, text=True)
    errors = []
    for line in result.stdout.splitlines():
        if line.startswith("{"):
            payload = json.loads(line)
            if payload.get("reason") == "compiler-message" and payload["message"]["level"] == "error":
                errors.append(payload["message"])
    spans = [span["line_start"] for e in errors if expected in e["rendered"]
             for span in e["spans"] if span["file_name"] == "src/lib.rs" and span["is_primary"]]
    if (result.returncode != (101 if expected else 0) or (expected and not spans)
            or (execute and "1 passed" not in result.stdout)):
        raise SystemExit(name + "\n" + result.stderr[-800:] + "\n" +
                         "\n".join(e["rendered"] for e in errors)[:1800])
    return {"name": name, "expected": expected, "primary_lines": spans, "exit_code": result.returncode,
            "source": hashlib.sha256(source.encode()).hexdigest(),
            "lock": hashlib.sha256((directory / "Cargo.lock").read_bytes()).hexdigest()}


def run(base):
    yield probe(base, "counter", CODE + RUNTIME, plain=True,
                extra='tokio = {version="1",features=["macros","rt-multi-thread"]}')
    yield probe(base, "plain", CODE, plain=True)
    yield probe(base, "alias", CODE)
    yield probe(base, "private-shared", CODE + SHARED)
    yield probe(base, "off", "#[bird::actor] struct Disabled;", "E0433", features=False)
    yield probe(base, "unified-derive", "#[bird::actor] struct Disabled;", "E0433", features=False,
                extra=f'parrot-api-derive = {{path="{ROOT}/crates/parrot-api-derive",features=["actor-macros"]}}')
    yield probe(base, "missing", CODE.replace("Read }", "Read, Reset }"), "E0004")
    yield probe(base, "duplicate", CODE.replace("#[ask(Cmd::Read)]", "#[ask(Cmd::Add(n))]"),
                "duplicate message handler")
    yield probe(base, "type", CODE.replace("Add(u32)", "Add(u64)"), "E0308")
    yield probe(base, "binding", CODE.replace("Cmd::Add(n)", "Cmd::Add(other)"), "unbound argument")
    yield probe(base, "return", CODE.replace("-> u32 { *state }", "-> bool { *state }"), "E0308")
    yield probe(base, "tell-return", CODE.replace("{ *state += n; }", "-> u32 { n }"), "tell must return")
    yield probe(base, "wire", CODE + WIRE, extra=f"""parrot-api = {{path="{ROOT}/crates/parrot-api",features=["remote"]}}
serde = {{version="1",features=["derive"]}}""")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as temp:
        os.environ.setdefault("CARGO_TARGET_DIR", str(Path(temp)/"target"))
        print(json.dumps({"stages": list(run(Path(temp))), "passed": True, "verified_task_ids": []}, indent=2))

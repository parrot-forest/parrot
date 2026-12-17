#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Compile and run the same direct-channel consumer against both package sets."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = """use parrot::thread::mailbox::{MailboxItem, mpsc::MpscMailbox};
use parrot_api::{
    MessageDerive, ParrotMsgVariant, ParrotTypedDispatch,
    typed_channel::{consume_one, ReplyRx, ReplyTx, TypedActorRef, TypedEnvelope},
    types::{ActorResult, BoxedFuture},
};
use parrot_flume::{Sender, Receiver, bounded};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

#[derive(MessageDerive)]
#[message(result = "usize")]
struct Tick(Arc<AtomicUsize>);
impl Drop for Tick {
    fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); }
}
struct Count(usize);
impl ParrotTypedDispatch for Count {
    type Msg = Tick;
    type Reply = usize;
    fn dispatch(&mut self, tick: Tick) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            drop(tick);
            self.0 += 1;
            Ok(self.0)
        })
    }
}
impl ParrotMsgVariant<Count> for Tick {
    fn inject(tick: Tick) -> Tick { tick }
    fn extract(count: usize) -> ActorResult<usize> { Ok(count) }
}
fn sendable(f: impl Future<Output=()> + Send) -> impl Future<Output=()> + Send { f }

#[tokio::test]
async fn public_channels_and_cancellation() {
    let _: fn(&MpscMailbox) -> Sender<MailboxItem> = MpscMailbox::sender;
    let _: fn(Sender<TypedEnvelope<Count>>, String) -> TypedActorRef<Count, Tick>
        = TypedActorRef::new;
    let mut count = Count(0);
    let drops = Arc::new(AtomicUsize::new(0));
    for polls in 0..3 {
        let (tx, rx): (Sender<ActorResult<usize>>, Receiver<ActorResult<usize>>) = bounded(1);
        let (tx, rx): (ReplyTx<Count>, ReplyRx<Count>) = (tx, rx);
        let env = TypedEnvelope::new(Tick(drops.clone()), Some(tx));
        let mut future = Box::pin(sendable(consume_one(&mut count, env)));
        match polls {
            0 => drop(future),
            1 => {
                std::future::poll_fn(|cx| {
                    assert!(future.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                }).await;
                drop(future);
            }
            _ => future.await,
        }
        assert_eq!(drops.load(Ordering::SeqCst), polls + 1);
        assert_eq!(count.0, usize::from(polls == 2));
        if polls == 2 { assert_eq!(rx.try_recv().unwrap().unwrap(), 1); }
        assert!(rx.is_disconnected());
    }
}
"""


def run(base, published):
    name = "published" if published else "candidate"
    folder = base / name
    (folder / "tests").mkdir(parents=True)
    config = ['[package]', 'name = "channel-client"', 'version = "0.1.0"', 'edition = "2024"',
              '[workspace]', '[dependencies]',
              'tokio = { version = "1", features = ["macros", "rt"] }']
    for package, path in [("parrot-actor", "crates/parrot"), ("parrot-api", "crates/parrot-api"),
                          ("parrot-flume", "vendor/flume")]:
        value = '"=0.1.0"' if published else '{ path = ' + json.dumps(str(ROOT / path)) + ' }'
        config.append(f"{package} = {value}")
    (folder / "Cargo.toml").write_text("\n".join(config) + "\n")
    (folder / "tests/channels.rs").write_text(SOURCE)
    subprocess.run(["cargo", "generate-lockfile", "--offline", "--quiet"], cwd=folder, check=True)
    command = ["cargo", "test", "--offline", "--locked", "--test", "channels"]
    result = subprocess.run(command, cwd=folder, text=True, stdout=subprocess.PIPE, check=True)
    if "1 passed; 0 failed" not in result.stdout:
        raise RuntimeError(result.stdout)
    return {"name": name, "command": command, "exit_code": result.returncode,
            "lock_sha256": sha256((folder / "Cargo.lock").read_bytes()).hexdigest(),
            "output": result.stdout.strip()}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        os.environ.setdefault("CARGO_TARGET_DIR", str(Path(tmp) / "target"))
        print(json.dumps({"source_sha256": sha256(SOURCE.encode()).hexdigest(),
                          "stages": [run(Path(tmp), True), run(Path(tmp), False)],
                          "passed": True, "verified_task_ids": []}, indent=2))

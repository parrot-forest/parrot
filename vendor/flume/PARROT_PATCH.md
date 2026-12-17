# Deferred receiver notifications

An already registered asynchronous receive removes its registration while
claiming the queued item under the same lock. Sibling wake callbacks and
registration destruction run after unlock. A panic at that point cannot
revoke the claimed item. This applies to both futures and streams. Cancelled
waiters still transfer notifications to another receiver.

Cancelling an asynchronous receive or stream during an owner panic still
unregisters the waiter. A secondary panic from the last waker's destructor
is contained. Normal cancellation propagates the destructor panic after
unlinking. The zero-capacity checks in `mailbox_capacity.rs` verify that
no stale registration can admit a send and that a new handoff succeeds.

On the first poll, a send or receive prepares a waker outside the queue
lock. Only an operation that needs to wait transfers it to a hook. The
unused registration is retired after unlock with panic containment, so
immediate sends, disconnected payloads and dequeued items retain their
original outcomes even if the cloned waker's destructor panics.

Ordinary, deferred and revocable sends share the same capacity check.
An asynchronous waiter does not free a buffered slot until a value is
removed. Zero-capacity handoff still requires a registered receiver.
When a competing receiver dequeues a value, a promoted sender can wake
another parked receiver. Draining takes a snapshot without filling the
released slots. New sends first admit older pending offers in order, so
dropping the last receiver immediately after drain can still reject them.
Length, empty and full queries can also admit these offers. When they do,
the same refill operation schedules notifications for waiting receivers.
No subsequent send or unsolicited receiver poll is required for progress.
On receive, each newly admitted value left in the queue also needs a
notification. A handoff to a blocking receiver frees a slot immediately.
The notification loop gives that slot to an older queued offer before a
fresh send can take it, including when a cancelled async receiver passes
its notification on. This is iterative even with many blocking receivers.
The mixed blocking/async tests in `src/async.rs` exercise these transitions.
The standalone library retains its original crate name `flume` under the
package name `parrot-flume`. Tests use futures and Tokio in place of
async-std. Cancellation tests register both receivers before sending.
Concurrent receiver tests join the sender and check every message ID.
The independent lockfile is included in the dependency audit. CI interprets
the mixed handoffs and Parrot mailbox tests with strict-provenance Miri.
The integration tests
in `crates/parrot-api/tests/mailbox_capacity.rs` exercise these contracts.

The rendezvous regression test establishes the absence of a waiting receiver
through ownership, then checks zero-capacity Full/Timeout results, retained
payloads, empty queues, real handoffs and disconnection. It does not infer
sender startup from a sleep in another thread. A separate watchdog guards
liveness; scheduler latency is not treated as a channel timing guarantee.

Based on flume 0.11.1. `UPSTREAM.json` records the unmodified registry source
hashes; upstream licenses and tests are retained.

Parrot's managed typed mailbox must serialize admission against sealing. The
ordinary `try_send` implementation can invoke an asynchronous receiver waker
while both Flume's queue lock and Parrot's admission lock are held, and before
the message has been inserted. A waker that seals the managed channel deadlocks.
A reentrant application mutex alone would not make the queued message visible
before that callback runs.

`Sender::try_send_deferred` returns the send result and a notification guard.
It completes queue insertion or synchronous receiver handoff under Flume's
existing channel lock. Dropping the guard then notifies all selected receivers.
Parrot releases its admission lock before dropping this guard. Full and closed
errors retain their original payload. A full result can carry notifications
for previously waiting senders after a drain. Stream
waiters remain distinct from one-shot waiters, so all required receivers are
notified without duplicating the message. A panicking callback does not suppress
other selected notifications. Disposal of the retained hook is separately caught
because a cancelled future can leave the guard as a user waker's last owner;
its first panic resumes after notification, unless
already unwinding. Additional user panic payloads are deliberately leaked to
avoid their destructors skipping notifications or causing a second unwind.

Notifications record their responsibility before the channel lock is released.
Cancelling a selected receive future before delivery therefore transfers the
notification to another waiter. A blocking waiter receives the message in its
slot; an async waiter is notified without reordering the queue. Ordinary sends,
pending-send transfers, cancellation and disconnect also deliver their collected
notifications after releasing the queue lock. Initial waker cloning happens
before entering the queue lock, because a RawWaker clone is executable user
code. Notification takes the registered waker and invokes it outside the
registration lock, without cloning it there. A later poll reinstalls its current
waker when needed. Replacement clones and disposes wakers outside the lock and
rechecks the notification flag after cloning: the clone callback may itself
commit a message or release capacity and consume the old registration.

A receiver rechecks the queue and rearms under one lock, consuming the previous
notification flag exactly once. This avoids duplicate registrations on spurious
polls and a missed message between an empty read and rearming. Completed receive
futures remove their registrations immediately.

Existing public APIs remain available. Only the deferred API lets callers
postpone notifications beyond the call to release their own locks. RawWaker
contracts cover clone lock boundaries, sends and receives during replacement,
and clone panics preserving queue usability and the previous registration.
The caller remains responsible for a valid RawWaker vtable and its ownership.
Four elided return lifetimes and deprecated Cargo key spellings are also made
explicit without changing their types or dependency features.

The fork is consumed through explicit local path dependencies by parrot-api,
parrot and the local rumqttc dependency, including their use from standalone
example and POC workspaces. MQTT cleanup has the same reentrant publisher wake
hazard, so it must not silently use the unfixed registry source.
These dependencies deliberately have no registry fallback version: the upstream
0.11.1 package lacks the required API and fixes. Publishing to a registry requires
a separately published fork or an upstream release containing these changes,
then a verified dependency migration; current source builds use this directory.
The vendored test workspace retains a lockfile and is tested separately from the
main workspace. No performance benefit is claimed without measurement.

The local test and benchmark targets also pass strict Clippy without ignoring
warnings. Stream forwarding checks the complete ordered 0..1000 result and both
task completions under a shared timeout; the disconnect fixture requires its
send to succeed. Boolean assertions, imports, redundant casts and closures are
updated without reducing the original channel or benchmark workloads.

`Receiver::disconnect_deferred` closes admission under the channel lock and
returns a notification guard, leaving committed values readable or drainable.
Pending send registrations are removed without committing their values; those
values remain owned by the send futures. Repeated disconnection is idempotent.
Ordinary last-endpoint disconnection uses the same path. It must not pull pending
sends into a queue that has already been drained. Parrot's native MPSC mailbox
disconnects before draining and isolates notification failures from independent
message disposal. The new `disconnect` tests cover delayed callbacks, repeat
disconnection, preserved queued values, rejected pending sends and last-receiver
release. Public send/receive APIs retain their existing signatures.

The three blocking timeout/deadline tests check the API contract rather than a
five-millisecond operating-system scheduling window. An empty connected channel
cannot report Timeout before its deadline; errors distinguish disconnection and
preserve unsent values. Zero or expired deadlines still consume ready messages,
and timed-out registrations must not steal later sends or retain queued payloads.
A separate five-second watchdog detects a stuck test. These functional checks
no longer need the previous macOS/Windows ignore attributes. This does not change
channel implementation, performance gates, or claim real-time scheduling bounds.

Relative send, receive and selector timeouts accept the full range of
`Duration`. A deadline beyond the platform monotonic clock's range waits for a
channel event, including disconnection. Representable deadlines use the same
timed wait as the absolute-deadline APIs. The maximum-duration contracts cover
rendezvous, buffered values, and the original payload on failed delivery.

Selector receive arms rearm under the queue lock when another receiver takes
the signalled value. Repeated empty polls retain a single registration.
The selector consumes queued operation tokens before parking because multiple
thread notifications can share a single unpark permit.

Selector arms share a single decision. Choosing a queued send, receiving
a value, reporting a disconnection and timing out compete for that decision.
Zero-capacity selector receives use a dedicated slot. A rendezvous between
two selectors reserves both decisions in a stable lock order and cannot
pair two arms of the same selector. A timeout checks for a committed
handoff even when its notification has not run. The decision precedes
mapper callbacks. Each arm stores its selected result until all registrations
are detached and any pending notifications are transferred. A mapper can
then send to a sibling's channel or wait for its receiver without the losing
arm intercepting the notification. Dropping the selector also detaches arms
during unwind. Buffered receives retain their rearm behavior.

Async send and receive futures report termination after their own result has
been observed. This lets a fused select deliver the queued handoff or the
unsent value on disconnect and prevents a completed receive from consuming
another item. Receive streams continue to drain buffered messages on closure.

With the async feature, `SendGate::send_deferred` admits a value immediately
or registers a revocable offer in the bounded channel's normal sender queue.
Receivers can claim an offer through the existing synchronous, asynchronous or
selector APIs, including on a zero-capacity channel. Each pending offer shares
one waker between transport completion and gate closure. A deferred callback
can arrive after the receipt has observed the outcome. Closing a gate revokes
its unclaimed offers across channels. A receiver that claimed an offer before
close keeps the value. Dropping an unclaimed receipt withdraws the offer.
Tests cover both ownership outcomes, sender callbacks and cancellation.
The new send gate module and its tests are licensed under AGPL-3.0-only.

When a receive also transfers waiting senders into a buffered channel, their
notifications run after the transport lock is released. A panic in a sender
callback must allow the receiver to return the previously queued head and the
next receiver to obtain the newly admitted value. The mixed-sender regression
checks both values, the sender receipt and the empty queue after both reads.

An async sender keeps the unsent item until the task waker clone succeeds.
After an unwinding registration failure, a retained sink can flush that same
item exactly once. Cancelling a queued send first withdraws the offer under
the queue lock. After releasing the lock it retires any unclaimed value and
the observer separately. If the owner is already unwinding, secondary cleanup
panics are contained. Ordinary cancellation still propagates the first failure.
The receiver race in `src/clone_contracts.rs` and the Parrot integration test
`test_typed_delivery_unwind` exercise these contracts.

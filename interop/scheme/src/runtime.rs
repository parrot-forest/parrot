use crate::{Context, Datum, Error, Mode, Result, value};
use parrot_scheme_rust::{
    Error as VmError, ErrorKind, HostOutcome, Limits, NativeFunction, NativeLibrary, PendingToken,
    RunState, Vm,
};
use std::time::Instant;
use tokio::sync::mpsc;

struct Pending {
    key: String,
    body: Datum,
    mode: Mode,
    token: PendingToken,
    slot: crate::metrics::Slot,
}

fn outbound(
    mode: Mode,
    tx: mpsc::Sender<Pending>,
    deadline: Instant,
    counters: crate::metrics::Counters,
) -> parrot_scheme_rust::Result<NativeFunction> {
    NativeFunction::asynchronous(2, 2, move |ctx, args| {
        let Datum::String(key) = ctx.export(&args[0])? else {
            return Err(VmError::new(ErrorKind::Type, "expected an operation key"));
        };
        let body = ctx.export(&args[1])?;
        let left = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| VmError::new(ErrorKind::HostTimeout, "deadline"))?;
        let token = ctx.pending(left, || Ok(()), || Ok(()))?;
        tx.try_send(Pending {
            key,
            body,
            mode,
            token: token.clone(),
            slot: counters.slot(),
        })
        .map_err(|_| VmError::new(ErrorKind::Host, "bridge queue full or closed"))?;
        Ok(HostOutcome::Pending(token))
    })
}

struct Session {
    vm: Vm,
    counters: crate::metrics::Counters,
    closed: bool,
}
impl Drop for Session {
    fn drop(&mut self) {
        if !self.closed && self.vm.close_interaction().is_err() {
            self.counters.lock().cleanup_failures += 1;
        }
    }
}

impl Context {
    /// Run trusted source with an owned input. Requires a Tokio runtime with time enabled.
    /// Dropping this future closes the VM, but cannot roll back a dispatched write.
    pub async fn run(&self, name: &str, source: &str, input: Datum) -> Result<Datum> {
        self.evaluate(name, source, input, None).await
    }

    pub(crate) async fn evaluate(
        &self,
        name: &str,
        source: &str,
        input: Datum,
        library: Option<&str>,
    ) -> Result<Datum> {
        self.traced("bridge.evaluate", |ctx| async move {
            ctx.evaluate_inner(name, source, input, library).await
        })
        .await
    }

    async fn evaluate_inner(
        &self,
        name: &str,
        source: &str,
        input: Datum,
        library: Option<&str>,
    ) -> Result<Datum> {
        self.remaining()?;
        value::check(&input)?;
        self.charge()?;
        let _vm = self.enter(true)?;
        let mut active = self.clone();
        active.in_call = true;
        let counters = &self.generation.counters;
        let _timer = counters.begin(true);
        let mut session = Session {
            counters: counters.clone(),
            vm: Vm::new(Limits {
                instructions: 500_000,
                heap_bytes: 32 << 20,
                heap_objects: 90_000,
                source_bytes: 64 << 10,
                output_bytes: 4096,
                number_bits: 256,
                ..Default::default()
            })?,
            closed: false,
        };
        let vm = &mut session.vm;
        vm.set_filesystem(None)?;
        let (tx, mut rx) = mpsc::channel(1);
        let request = NativeFunction::new(0, 0, move |ctx, _| Ok(vec![ctx.import(&input)?]))?;
        vm.add_native_library(NativeLibrary::new(
            "parrot actor",
            vec![1],
            [
                ("request".into(), request),
                (
                    "actor-ask".into(),
                    outbound(Mode::Ask, tx.clone(), self.deadline, counters.clone())?,
                ),
                (
                    "actor-tell".into(),
                    outbound(Mode::Tell, tx.clone(), self.deadline, counters.clone())?,
                ),
            ]
            .into(),
        )?)?;
        vm.add_native_library(NativeLibrary::new(
            "parrot component",
            vec![1],
            [(
                "component-call".into(),
                outbound(Mode::Call, tx, self.deadline, counters.clone())?,
            )]
            .into(),
        )?)?;
        if let Some(library) = library {
            vm.add_library_source_named(name, library)?;
        }
        vm.start_named(name, source)?;

        let result = loop {
            self.remaining()?;
            match vm.run_slice(512)? {
                RunState::Yielded => tokio::task::yield_now().await,
                RunState::Waiting { remaining } => {
                    let mut pending = rx.try_recv().map_err(|_| Error::InvalidValue)?;
                    pending.slot.dequeue();
                    let budget = remaining.min(self.remaining()?);
                    let reply = tokio::select! {
                        biased;
                        _ = self.closed.cancelled() => return Err(Error::OutcomeUnknown),
                        result = tokio::time::timeout(budget,
                            active.dispatch(pending.mode, pending.key, pending.body)) =>
                            result.map_err(|_| Error::OutcomeUnknown)??,
                    };
                    pending
                        .slot
                        .deliver(self.remaining().is_ok() && pending.token.succeed(vec![reply])?)?;
                }
                RunState::Complete(result) => {
                    self.remaining()?;
                    if result.exit_status.is_some() || result.objects.len() != 1 {
                        return Err(Error::InvalidValue);
                    }
                    let answer = vm.export_value(&result.objects[0])?;
                    value::check(&answer)?;
                    break answer;
                }
            }
        };
        let closed = vm.close_interaction();
        session.closed = true;
        closed.inspect_err(|_| counters.lock().cleanup_failures += 1)?;
        Ok(result)
    }
}

use parrot_scheme_rust::{Datum, HostOutcome, NativeFunction, NativeLibrary, RunState, Vm};
use std::time::Duration;

fn drive(vm: &mut Vm) -> RunState {
    for _ in 0..1000 {
        match vm.run_slice(512).unwrap() {
            RunState::Yielded => continue,
            state => return state,
        }
    }
    panic!("VM did not suspend or complete")
}

#[test]
fn first_reply_wins_and_retired_tokens_cannot_resume_replacement_vm() {
    let mut retired: Option<parrot_scheme_rust::PendingToken> = None;
    for complete in [false, true, true] {
        let mut vm = Vm::default();
        let op = NativeFunction::asynchronous(0, 0, |ctx, _| {
            Ok(HostOutcome::Pending(ctx.pending(
                Duration::from_secs(10),
                || Ok(()),
                || Ok(()),
            )?))
        })
        .unwrap();
        vm.add_native_library(
            NativeLibrary::new("test pending", vec![1], [("get".into(), op)].into()).unwrap(),
        )
        .unwrap();
        vm.start_named("completion", "(import (rnrs) (test pending)) (get)")
            .unwrap();
        assert!(matches!(drive(&mut vm), RunState::Waiting { .. }));
        let token = vm.pending_operation().unwrap();
        if let Some(old) = retired {
            assert!(old.is_retired());
            assert!(!old.same_generation(&token));
            assert!(!old.succeed(vec![Datum::Boolean(false)]).unwrap());
            assert!(matches!(drive(&mut vm), RunState::Waiting { .. }));
        }
        if complete {
            assert!(token.succeed(vec![Datum::Boolean(true)]).unwrap());
            assert!(!token.succeed(vec![Datum::Boolean(false)]).unwrap());
            assert_eq!(token.rejected_completions(), 1);
            let RunState::Complete(done) = drive(&mut vm) else {
                panic!("first reply lost")
            };
            assert_eq!(
                vm.export_value(&done.objects[0]).unwrap(),
                Datum::Boolean(true)
            );
        }
        vm.close_interaction().unwrap();
        retired = Some(token);
    }
}

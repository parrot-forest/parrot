// SPDX-License-Identifier: AGPL-3.0-only
use parrot_scheme::{ActorCommand, ActorHostBackend, Datum, Error, ParrotSystemBackend, Result};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test]
async fn absent_controls_never_simulate_effects() {
    use ActorCommand::*;
    let system = ParrotSystemBackend::new();
    let count = Arc::new(AtomicUsize::new(0));
    let fired = count.clone();
    system.register_local_actor("/worker", move |value| {
        fired.fetch_add(1, Ordering::SeqCst);
        Ok(value)
    });
    let caller = "/caller";
    for command in [
        Spawn {
            name: "new".into(),
            source: "(error \"never\")".into(),
        },
        Watch {
            target: "/worker".into(),
        },
        ScheduleOnce {
            delay: Duration::from_millis(5),
            target: "/worker".into(),
            body: Datum::Boolean(true),
        },
        SchedulePeriodic {
            initial_delay: Duration::ZERO,
            interval: Duration::from_millis(5),
            target: "/worker".into(),
            body: Datum::Boolean(true),
        },
        ScheduleCancel {
            timer_id: "timer-1".into(),
        },
        Stop {
            target: "/worker".into(),
        },
    ] {
        assert!(matches!(
            system.handle_command(caller, command).await,
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(matches!(
        system
            .handle_command(
                caller,
                Lookup {
                    path: "/user/new".into()
                }
            )
            .await,
        Ok(Datum::Boolean(false))
    ));
    assert!(matches!(
        system
            .handle_command(
                caller,
                Tell {
                    target: "/worker".into(),
                    body: Datum::Boolean(false)
                }
            )
            .await,
        Ok(Datum::Boolean(true))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

struct Host;
impl ActorHostBackend for Host {
    fn handle_command(
        &self,
        caller: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = Result<Datum>> + Send + '_>> {
        let allowed = caller == "/owner";
        Box::pin(async move {
            if !allowed {
                return Err(Error::Denied);
            }
            match command {
                ActorCommand::Spawn { name, source } if name == "worker" && source == "(run)" => {
                    Ok(Datum::String("/bound".into()))
                }
                _ => Err(Error::Unsupported),
            }
        })
    }
}

#[tokio::test]
async fn control_dispatch_preserves_caller_and_supports_revocation() {
    let system = ParrotSystemBackend::new();
    let spawn = || ActorCommand::Spawn {
        name: "worker".into(),
        source: "(run)".into(),
    };
    system.set_control_host(Some(Arc::new(Host)));
    assert!(matches!(
        system.handle_command("/other", spawn()).await,
        Err(Error::Denied)
    ));
    assert!(
        matches!(system.handle_command("/owner",spawn()).await,Ok(Datum::String(path)) if path=="/bound")
    );
    system.set_control_host(None);
    assert!(matches!(
        system.handle_command("/owner", spawn()).await,
        Err(Error::Unsupported)
    ));
}

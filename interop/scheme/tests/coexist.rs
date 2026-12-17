// SPDX-License-Identifier: AGPL-3.0-only
use parrot::prelude::*;
use parrot_api::{
    address::{ActorRef, ActorRefExt},
    typed_channel::TypedActorRef,
};
use parrot_scheme::{Datum, Entry, Error, Number, Ownership, Registry, Result};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub struct Add(i64);
impl Message for Add {
    type Result = i64;
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Add))]
struct Legacy(i64);
impl TypedReceive<Add> for Legacy {
    fn receive_typed(&mut self, Add(n): Add) -> BoxedFuture<'_, ActorResult<i64>> {
        self.0 += n;
        Box::pin(async move { Ok(self.0) })
    }
}
struct Manual(i64);
impl parrot_api::ParrotTypedDispatch for Manual {
    type Msg = Add;
    type Reply = i64;
    fn dispatch(&mut self, Add(n): Add) -> BoxedFuture<'_, ActorResult<i64>> {
        self.0 += n;
        Box::pin(async move { Ok(self.0) })
    }
}
impl parrot_api::ParrotMsgVariant<Manual> for Add {
    fn inject(msg: Add) -> Add {
        msg
    }
    fn extract(v: i64) -> ActorResult<i64> {
        Ok(v)
    }
}
enum Command {
    Add(i64),
    Read,
}
struct Modern;
#[actor(message=Command,state=i64)]
impl Modern {
    fn pre_start(&self) -> ActorResult<i64> {
        Ok(0)
    }
    #[tell(Command::Add(n))]
    fn add(&self, n: i64, state: &mut i64) {
        *state += n;
    }
    #[ask(Command::Read)]
    fn read(&self, state: &i64) -> i64 {
        *state
    }
}

fn number(n: i64) -> Datum {
    Datum::Number(Number::integer(n))
}
fn decode(d: Datum) -> Result<Add> {
    let Datum::Number(v) = d else {
        return Err(Error::InvalidValue);
    };
    v.as_integer()?
        .try_into()
        .map(Add)
        .map_err(|_| Error::InvalidValue)
}
fn end() -> Instant {
    Instant::now() + Duration::from_secs(20)
}
const SOURCE: &str = r#"(import (rnrs) (parrot actor))
(let* ((a (actor-tell "method.add/v1" (request)))
       (b (actor-tell "legacy.add/v1" (request)))
       (c (actor-tell "manual.add/v1" (request)))
       (d (actor-tell "dynamic.add/v1" (request))))
  (list a b c d (actor-ask "method.read/v1" 0)
        (actor-ask "legacy.read/v1" 0)
        (actor-ask "manual.read/v1" 0)
        (actor-ask "dynamic.read/v1" 0)))"#;
const KEYS: [&str; 8] = [
    "method.add/v1",
    "legacy.add/v1",
    "manual.add/v1",
    "dynamic.add/v1",
    "method.read/v1",
    "legacy.read/v1",
    "manual.read/v1",
    "dynamic.read/v1",
];

async fn exercise(
    method: ModernRef,
    legacy: TypedActorRef<Legacy, Add>,
    manual: TypedActorRef<Manual, Add>,
    dynamic: Arc<dyn ActorRef>,
) -> Result<()> {
    let registry = || -> Result<Registry> {
        let mut r = Registry::new();
        r.tell(KEYS[0], method.0.clone(), |d| {
            Ok(ModernRequest(Command::Add(decode(d)?.0)))
        })?;
        r.ask(
            KEYS[4],
            method.0.clone(),
            |d| match decode(d)? {
                Add(0) => Ok(ModernRequest(Command::Read)),
                _ => Err(Error::InvalidValue),
            },
            |reply| match reply {
                ModernResponse::Read(n) => Ok(number(n)),
                _ => Err(Error::InvalidValue),
            },
        )?;
        r.tell(KEYS[1], legacy.clone(), decode)?;
        r.ask(KEYS[5], legacy.clone(), decode, |v| Ok(number(v)))?;
        r.tell(KEYS[2], manual.clone(), decode)?;
        r.ask(KEYS[6], manual.clone(), decode, |v| Ok(number(v)))?;
        r.dynamic_tell(KEYS[3], dynamic.clone(), decode)?;
        r.dynamic_ask(KEYS[7], dynamic.clone(), decode, |v| Ok(number(v)))?;
        Ok(r)
    };
    let expected = |n| {
        Datum::List(
            [vec![Datum::Boolean(true); 4], vec![number(n); 4]].concat(),
            None,
        )
    };
    let entry = Entry::admit("matrix", SOURCE, Sha256::digest(SOURCE).into())?;
    let first = entry
        .launch(
            Ownership::borrowed(),
            async { registry() },
            "matrix",
            &KEYS.map(|key| (key, key)),
            number(7),
            end(),
        )
        .await?;
    assert_eq!(first, expected(7));
    let host = registry()?.build();
    let ctx = host.scope(&KEYS, end())?;
    assert_eq!(ctx.run("matrix", SOURCE, number(5)).await?, expected(12));
    host.drain(end()).await?;
    assert!(ctx.run("matrix", SOURCE, number(1)).await.is_err());
    assert_eq!(method.read().await.unwrap(), 12);
    method.add(1).await.unwrap();
    assert_eq!(method.read().await.unwrap(), 13);
    assert_eq!(legacy.ask(Add(1)).await.unwrap(), 13);
    assert_eq!(manual.ask(Add(1)).await.unwrap(), 13);
    assert_eq!(dynamic.ask(Add(1)).await.unwrap(), 13);
    method.0.stop().await.unwrap();
    legacy.stop().await.unwrap();
    manual.stop().await.unwrap();
    dynamic.stop().await.unwrap();
    println!("FLOW_COEXIST hosts=2 views=4 tell=8 ask=8 post_drain=4 stale=denied");
    Ok(())
}
macro_rules! check {
    ($sys:ident) => {{
        let modern = $sys
            .spawn_typed::<_, ModernRequest>(ModernManaged::from(Modern), "/modern")
            .await
            .unwrap();
        let legacy = $sys
            .spawn_typed::<_, Add>(Legacy(0), "/legacy")
            .await
            .unwrap();
        let manual = $sys
            .spawn_typed::<_, Add>(Manual(0), "/manual")
            .await
            .unwrap();
        let dynamic = $sys
            .spawn_typed::<_, Add>(Legacy(0), "/dynamic")
            .await
            .unwrap();
        exercise(ModernRef(modern), legacy, manual, dynamic.into_dyn().into())
            .await
            .unwrap();
    }};
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_hosts_and_views() {
    let system = start_thread(Default::default()).unwrap();
    check!(system);
    close_thread(&system).await.unwrap();
}
#[test]
fn actix_hosts_and_views() {
    actix::System::new().block_on(async {
        let system = Arc::new(
            parrot::actix::ActixActorSystem::with_settings(Default::default())
                .await
                .unwrap(),
        );
        check!(system);
        system.as_ref().clone().shutdown().await.unwrap();
    })
}

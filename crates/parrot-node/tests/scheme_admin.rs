//! End-to-end Admin V2 & Wire 1.0 integration tests for `ArtifactRef::Scheme`
//! / `AdminArtifactRef::Scheme` dynamic deployment in `parrot-node`.

#[cfg(not(feature = "scheme"))]
mod disabled {
    use parrot::thread::system::ThreadActorSystem;
    use parrot_node::NodeComponentExecutor;
    use parrot_remote::admin_v2::{
        v2_err, AdminArtifactRef, AdminInstancePolicy, AdminReplyV2, ComponentDeploy,
        ComponentExecutor as _,
    };

    #[tokio::test]
    async fn scheme_artifact_rejected_with_dialect_mismatch_when_feature_disabled() {
        let ts = ThreadActorSystem::try_shared(Default::default()).unwrap();
        let exec = NodeComponentExecutor::new(ts);
        let reply = exec
            .deploy(
                1,
                &ComponentDeploy {
                    name: "scheme-disabled".into(),
                    version: "1.0.0".into(),
                    artifact: AdminArtifactRef::Scheme {
                        entry: "demo.ss".into(),
                        digest: format!("sha256:{}", "a".repeat(64)),
                        security: Some("trusted".into()),
                        uri: None,
                    },
                    instances: AdminInstancePolicy::Singleton,
                    config: None,
                },
            )
            .await;
        assert!(
            matches!(
                reply,
                AdminReplyV2::Failed {
                    req_id: 1,
                    code: v2_err::DIALECT_MISMATCH,
                    ..
                }
            ),
            "expected DIALECT_MISMATCH without scheme feature, got: {reply:?}"
        );
    }
}

#[cfg(feature = "scheme")]
mod enabled {
    use async_trait::async_trait;
    use parrot::thread::{
        config::ThreadActorConfig, context::ThreadContext, system::ThreadActorSystem,
    };
    use parrot_api::{
        actor::{Actor, ActorState, EmptyConfig},
        address::ActorRefExt,
        errors::ActorError,
        types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
    };
    use parrot_node::{NodeComponentExecutor, SchemeAsk, SchemeTell};
    use parrot_remote::{
        admin_v2::{
            v2_err, AdminArtifactRef, AdminInstancePolicy, AdminReplyV2, ComponentDeploy,
            ComponentExecutor as _,
        },
        codec_registry::DatumEnvelope,
        sexpr::SExpr,
        LocalLookup, RemoteActorSystem, RemoteConfig,
    };
    use sha2::{Digest, Sha256};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::Duration;

    fn sha256_hex(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }

    struct TempFile(std::path::PathBuf);
    impl TempFile {
        fn write(suffix: &str, contents: &[u8]) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "parrot-scheme-admin-{}-{}-{suffix}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::write(&path, contents).unwrap();
            Self(path)
        }
        fn file_uri(&self) -> String {
            url::Url::from_file_path(&self.0).unwrap().into()
        }
    }
    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    struct EngineLookup(Arc<ThreadActorSystem>);

    #[async_trait]
    impl LocalLookup for EngineLookup {
        async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
            self.0.resolve_actor(path)
        }
    }

    struct RustEchoDatumActor;

    impl Actor for RustEchoDatumActor {
        type Config = EmptyConfig;
        type Context = ThreadContext<Self>;

        fn receive_message<'a>(
            &'a mut self,
            msg: BoxedMessage,
            _: &'a mut Self::Context,
        ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
            Box::pin(async move {
                let env = msg.downcast_ref::<DatumEnvelope>().ok_or_else(|| {
                    ActorError::MessageHandlingError("expected DatumEnvelope".into())
                })?;
                Ok(Box::new(DatumEnvelope {
                    type_key: env.type_key.clone(),
                    value: SExpr::List(vec![SExpr::Sym("rust-ack".into()), env.value.clone()]),
                }) as BoxedMessage)
            })
        }

        fn state(&self) -> ActorState {
            ActorState::Running
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admin_v2_scheme_deploy_inline_file_replace_drain_and_digest_rejection() {
        let ts = ThreadActorSystem::try_shared(Default::default()).unwrap();
        let exec = NodeComponentExecutor::new(ts.clone());

        // 1. Deploy inline Scheme component with mandatory SHA-256 verification
        let v1_source = r#"
    (import (rnrs) (parrot actor))
    (define count 0)
    (define (actor-started!) (set! count 10))
    (define (handle-message msg)
      (set! count (+ count 1))
      (list 'v1 count msg))
    (define (actor-stopped!) #t)
    "#;
        let v1_toml = format!("source = '''\n{v1_source}\n'''\n");
        // Extract exact parsed string from TOML so SHA-256 matches the exact inline source bytes
        let parsed_v1: toml::Table = toml::from_str(&v1_toml).unwrap();
        let exact_v1 = parsed_v1["source"].as_str().unwrap();

        let deploy_v1 = ComponentDeploy {
            name: "scheme-counter".into(),
            version: "1.0.0".into(),
            artifact: AdminArtifactRef::Scheme {
                entry: "counter.ss".into(),
                digest: sha256_hex(exact_v1.as_bytes()),
                security: Some("trusted".into()),
                uri: None,
            },
            instances: AdminInstancePolicy::Singleton,
            config: Some(v1_toml.as_bytes().to_vec()),
        };

        let reply = exec.deploy(1, &deploy_v1).await;
        assert!(
            matches!(reply, AdminReplyV2::Deployed { req_id: 1, .. }),
            "deploy v1 failed: {reply:?}"
        );
        let status = exec.status(100, "/user/scheme-counter").await;
        assert!(
            matches!(status, AdminReplyV2::Status { ref states, .. } if states.len() == 1 && states[0].version == "1.0.0" && states[0].state == "running"),
            "unexpected v1 status: {status:?}"
        );

        // Query deployed component via DatumEnvelope (+datum) and SchemeAsk / SchemeTell
        let actor = ts.resolve_actor("/user/scheme-counter").unwrap();
        let datum_reply: DatumEnvelope = actor
            .ask(DatumEnvelope {
                type_key: "bin:test.Counter#v1+datum".into(),
                value: SExpr::Sym("ping".into()),
            })
            .await
            .unwrap();
        assert_eq!(
            datum_reply.value,
            SExpr::List(vec![
                SExpr::Sym("v1".into()),
                SExpr::Int(11),
                SExpr::Sym("ping".into()),
            ])
        );

        let ask_reply = actor
            .ask(SchemeAsk {
                type_key: "application/parrot-sexpr".into(),
                payload: b"(hello 2)".to_vec(),
            })
            .await
            .unwrap();
        assert_eq!(
            std::str::from_utf8(&ask_reply.0).unwrap(),
            "(v1 12 (hello 2))"
        );

        let tell_reply = actor
            .ask(SchemeTell {
                type_key: "application/parrot-sexpr".into(),
                payload: b"bump".to_vec(),
            })
            .await
            .unwrap();
        assert!(tell_reply.0.is_empty());

        // 2. Reject tampered SHA-256 digest before touching running v1 component
        let bad_deploy = ComponentDeploy {
            name: "scheme-tampered".into(),
            version: "1.0.0".into(),
            artifact: AdminArtifactRef::Scheme {
                entry: "bad.ss".into(),
                digest: format!("sha256:{}", "0".repeat(64)),
                security: Some("trusted".into()),
                uri: None,
            },
            instances: AdminInstancePolicy::Singleton,
            config: Some(v1_toml.as_bytes().to_vec()),
        };
        let bad_reply = exec.deploy(2, &bad_deploy).await;
        assert!(
            matches!(
                bad_reply,
                AdminReplyV2::Failed {
                    req_id: 2,
                    code: v2_err::ARTIFACT_DIGEST,
                    ..
                }
            ),
            "expected ARTIFACT_DIGEST, got: {bad_reply:?}"
        );

        // 3. Verify L2 capability_sandbox denies unsafe umbrella (rnrs), then deploy v2 using (rnrs base)
        let unsafe_umbrella_src = br#"
    (import (rnrs) (parrot actor))
    (define (handle-message msg) (list 'denied msg))
    "#;
        let unsafe_file = TempFile::write("unsafe_umbrella.ss", unsafe_umbrella_src);
        let l2_denied = exec
            .deploy(
                29,
                &ComponentDeploy {
                    name: "scheme-l2-denied".into(),
                    version: "1.0.0".into(),
                    artifact: AdminArtifactRef::Scheme {
                        entry: "unsafe_umbrella.ss".into(),
                        digest: sha256_hex(unsafe_umbrella_src),
                        security: Some("l2".into()),
                        uri: Some(unsafe_file.file_uri()),
                    },
                    instances: AdminInstancePolicy::Singleton,
                    config: None,
                },
            )
            .await;
        assert!(
            matches!(l2_denied, AdminReplyV2::Failed { req_id: 29, ref detail, .. } if detail.contains("security:library-denied")),
            "expected L2 umbrella library denial, got: {l2_denied:?}"
        );

        let v2_source = br#"
    (import (rnrs base) (parrot actor))
    (define (handle-message msg)
      (list 'v2 msg))
    "#;
        let v2_file = TempFile::write("v2.ss", v2_source);
        let deploy_v2 = ComponentDeploy {
            name: "scheme-counter".into(),
            version: "2.0.0".into(),
            artifact: AdminArtifactRef::Scheme {
                entry: "v2.ss".into(),
                digest: sha256_hex(v2_source),
                security: Some("l2".into()),
                uri: Some(v2_file.file_uri()),
            },
            instances: AdminInstancePolicy::Singleton,
            config: None,
        };
        let conflict_reply = exec.deploy(30, &deploy_v2).await;
        assert!(
            matches!(conflict_reply, AdminReplyV2::Failed { req_id: 30, .. }),
            "expected conflict before draining v1, got: {conflict_reply:?}"
        );

        // Drain v1 gracefully before deploying v2
        let drain_v1 = exec.drain(31, "/user/scheme-counter", 5_000).await;
        assert!(
            matches!(
                drain_v1,
                AdminReplyV2::Drained {
                    req_id: 31,
                    drained: 1,
                    aborted: 0,
                }
            ),
            "drain v1 failed: {drain_v1:?}"
        );
        assert!(ts.resolve_actor("/user/scheme-counter").is_none());

        // Now deploy v2 from verified file:/// artifact with l2 security profile
        let replace_reply = exec.deploy(3, &deploy_v2).await;
        assert!(
            matches!(replace_reply, AdminReplyV2::Deployed { req_id: 3, .. }),
            "deploy v2 failed: {replace_reply:?}"
        );

        // Invalid security profile is rejected cleanly
        let bad_sec = ComponentDeploy {
            name: "scheme-bad-sec".into(),
            version: "1.0.0".into(),
            artifact: AdminArtifactRef::Scheme {
                entry: "v2.ss".into(),
                digest: sha256_hex(v2_source),
                security: Some("root-unrestricted".into()),
                uri: Some(v2_file.file_uri()),
            },
            instances: AdminInstancePolicy::Singleton,
            config: None,
        };
        let bad_sec_reply = exec.deploy(32, &bad_sec).await;
        assert!(
            matches!(bad_sec_reply, AdminReplyV2::Failed { req_id: 32, .. }),
            "invalid security profile must fail: {bad_sec_reply:?}"
        );

        let actor_v2 = ts.resolve_actor("/user/scheme-counter").unwrap();
        let v2_resp: DatumEnvelope = actor_v2
            .ask(DatumEnvelope {
                type_key: "bin:test.Counter#v1+datum".into(),
                value: SExpr::Int(99),
            })
            .await
            .unwrap();
        assert_eq!(
            v2_resp.value,
            SExpr::List(vec![SExpr::Sym("v2".into()), SExpr::Int(99)])
        );

        // 4. Deploy multi-instance Pool from file:/// artifact
        let pool_deploy = ComponentDeploy {
            name: "scheme-pool".into(),
            version: "1.0.0".into(),
            artifact: AdminArtifactRef::Scheme {
                entry: "pool.ss".into(),
                digest: sha256_hex(v2_source),
                security: Some("trusted".into()),
                uri: Some(v2_file.file_uri()),
            },
            instances: AdminInstancePolicy::Pool { count: 2 },
            config: None,
        };
        let pool_paths = match exec.deploy(4, &pool_deploy).await {
            AdminReplyV2::Deployed {
                req_id: 4,
                instances,
                ..
            } => instances,
            other => panic!("pool deploy failed: {other:?}"),
        };
        assert_eq!(pool_paths.len(), 2);
        for path in &pool_paths {
            let member = ts
                .resolve_actor(path)
                .unwrap_or_else(|| panic!("pool member {path} missing"));
            let r: DatumEnvelope = member
                .ask(DatumEnvelope {
                    type_key: "bin:test.Pool#v1+datum".into(),
                    value: SExpr::Sym("hi".into()),
                })
                .await
                .unwrap();
            assert_eq!(
                r.value,
                SExpr::List(vec![SExpr::Sym("v2".into()), SExpr::Sym("hi".into())])
            );
        }

        // 5. Graceful Drain removes route and rejects subsequent calls
        let drain_reply = exec.drain(5, "/user/scheme-counter", 5_000).await;
        assert!(
            matches!(
                drain_reply,
                AdminReplyV2::Drained {
                    req_id: 5,
                    drained: 1,
                    aborted: 0,
                }
            ),
            "drain failed: {drain_reply:?}"
        );
        assert!(
            ts.resolve_actor("/user/scheme-counter").is_none(),
            "drained component route must be removed"
        );
        let post_drain = actor_v2
            .ask(DatumEnvelope {
                type_key: "bin:test.Counter#v1+datum".into(),
                value: SExpr::Int(1),
            })
            .await;
        assert!(post_drain.is_err(), "drained actor must reject new calls");

        let stop_pool = exec.stop(6, "/user/scheme-pool").await;
        assert!(matches!(stop_pool, AdminReplyV2::Stopped { req_id: 6, .. }));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admin_v2_deployed_scheme_component_calls_remote_node_over_wire_v1() {
        // Node A hosts a Rust DatumEnvelope actor
        let engine_a = ThreadActorSystem::try_shared(Default::default()).unwrap();
        engine_a
            .spawn_at(
                RustEchoDatumActor,
                "/user/rust-echo",
                None,
                ThreadActorConfig::default(),
            )
            .await
            .unwrap();
        let mut cfg_a = RemoteConfig::mem("node-a").with_insecure_development();
        cfg_a.heartbeat_enabled = false;
        let remote_a =
            RemoteActorSystem::new(cfg_a, Arc::new(EngineLookup(engine_a.clone()))).unwrap();
        remote_a.start().await.unwrap();

        // Node B hosts AdminV2Executor wired to remote_b, connected to Node A over Wire 1.0 mem transport
        let engine_b = ThreadActorSystem::try_shared(Default::default()).unwrap();
        let mut cfg_b = RemoteConfig::mem("node-b").with_insecure_development();
        cfg_b.heartbeat_enabled = false;
        let remote_b =
            RemoteActorSystem::new(cfg_b, Arc::new(EngineLookup(engine_b.clone()))).unwrap();
        remote_b.start().await.unwrap();

        RemoteActorSystem::connect_mem_pair(&remote_a, &remote_b)
            .await
            .unwrap();

        let exec_b =
            NodeComponentExecutor::new(engine_b.clone()).with_remote(Arc::downgrade(&remote_b));
        let bridge_src = br#"
    (import (rnrs) (parrot actor))
    (define (handle-message msg)
      (let ((downstream (parrot-ask "parrot://node-a/user/rust-echo" msg 5000)))
        (list 'node-b-orchestrated downstream)))
    "#;
        let bridge_file = TempFile::write("bridge.ss", bridge_src);

        let deploy_reply = exec_b
            .deploy(
                10,
                &ComponentDeploy {
                    name: "scheme-bridge".into(),
                    version: "1.0.0".into(),
                    artifact: AdminArtifactRef::Scheme {
                        entry: "bridge.ss".into(),
                        digest: sha256_hex(bridge_src),
                        security: Some("trusted".into()),
                        uri: Some(bridge_file.file_uri()),
                    },
                    instances: AdminInstancePolicy::Singleton,
                    config: None,
                },
            )
            .await;
        assert!(
            matches!(deploy_reply, AdminReplyV2::Deployed { req_id: 10, .. }),
            "deploy scheme-bridge failed: {deploy_reply:?}"
        );

        // Call Node B's dynamically deployed Scheme component FROM Node A over Wire 1.0 (+datum);
        // Node B's Scheme component in turn calls Node A's Rust actor over Wire 1.0 (+datum)!
        let remote_scheme_ref = remote_a
            .remote_ref("parrot://node-b/user/scheme-bridge")
            .unwrap();
        let reply_box = parrot_api::address::ActorRef::send_with_timeout(
            &remote_scheme_ref,
            Box::new(DatumEnvelope {
                type_key: "bin:test.RoundTrip#v1+datum".into(),
                value: SExpr::Str("federated-ok".into()),
            }),
            Some(Duration::from_secs(5)),
        )
        .await
        .unwrap();
        let reply_env = reply_box.downcast_ref::<DatumEnvelope>().unwrap();
        assert_eq!(
            reply_env.value,
            SExpr::List(vec![
                SExpr::Sym("node-b-orchestrated".into()),
                SExpr::List(vec![
                    SExpr::Sym("rust-ack".into()),
                    SExpr::Str("federated-ok".into()),
                ]),
            ])
        );

        let drain_bridge = exec_b.drain(11, "/user/scheme-bridge", 5_000).await;
        assert!(matches!(
            drain_bridge,
            AdminReplyV2::Drained { req_id: 11, .. }
        ));
        let _ = remote_a.shutdown().await;
        let _ = remote_b.shutdown().await;
    }
}

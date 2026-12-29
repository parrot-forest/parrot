use parrot_orchestration_durable::{
    FileAtomicDurableStore, FileDurableServiceStore, FileIdempotencyStore,
};
use parrot_orchestration_runtime::{
    CheckpointStore, DurableNamespace, IdempotencyStore, LeaseStore, OutboxStore,
};

fn scopes() -> [DurableNamespace; 3] {
    [
        DurableNamespace::new("orders", "rt", "a/b", "c"),
        DurableNamespace::new("orders", "rt", "a", "b/c"),
        DurableNamespace::new("orders/rt", "a", "b", "c"),
    ]
}

#[tokio::test]
async fn scoped_slash_fields_cannot_share_claims_or_tenants() {
    let root = tempfile::tempdir().unwrap();
    for (i, scope) in scopes().iter().enumerate() {
        let svc = FileDurableServiceStore::new_scoped(root.path(), scope);
        assert!(
            svc.claim_lease("payment").await.unwrap().is_some(),
            "scope {i} already charged"
        );
        svc.bind_run_tenant("one", &format!("owner-{i}"))
            .await
            .unwrap();
    }
    for (i, scope) in scopes().iter().enumerate() {
        let db = FileDurableServiceStore::new_scoped(root.path(), scope);
        assert_eq!(
            db.run_tenant("one").await.unwrap(),
            Some(format!("owner-{i}"))
        );
        assert!(db.claim_lease("payment").await.unwrap().is_none());
    }
}

#[tokio::test]
async fn legacy_ambiguous_directory_must_block_new_claims_and_reads() {
    let root = tempfile::tempdir().unwrap();
    let old = FileIdempotencyStore::new_in_namespace(root.path(), "orders/rt/a/b/c");
    let scoped = FileAtomicDurableStore::new_scoped(root.path(), &scopes()[0]);
    assert!(old.claim_lease("payment").await.unwrap().is_some());
    assert!(scoped.load("order").await.is_err());
    for scope in scopes() {
        let db = FileDurableServiceStore::new_scoped(root.path(), &scope);
        assert!(db.claim_lease("another").await.is_err());
        assert!(db.pending("order", 3).await.is_err());
        assert!(db
            .acquire("key".into(), "worker".into(), 1, 100)
            .await
            .is_err());
        assert!(db.bind_run_tenant("order", "t").await.is_err());
    }
}

#[tokio::test]
async fn ordinary_legacy_keys_remain_readable_and_long_keys_fit_one_component() {
    let root = tempfile::tempdir().unwrap();
    let old = FileIdempotencyStore::new_in_namespace(root.path(), "shop/rt/t/");
    assert!(old.claim_lease("payment").await.unwrap().is_some());
    let scope = DurableNamespace::new("shop", "rt", "t", "");
    assert_eq!(scope.key(), "shop/rt/t/");
    assert!(FileIdempotencyStore::new_scoped(root.path(), &scope)
        .claim_lease("payment")
        .await
        .unwrap()
        .is_none());
    for name in ["租".repeat(512), "租/".repeat(512)] {
        let scope = DurableNamespace::new("shop", "rt", name, "");
        assert!(FileIdempotencyStore::new_scoped(root.path(), &scope)
            .claim_lease("payment")
            .await
            .unwrap()
            .is_some());
    }
}

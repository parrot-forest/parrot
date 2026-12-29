//! Run-scoped verification and read-only recovery of external child receipts.
use super::*;
use parrot_orchestration_runtime::CancellationHandle;
use parrot_workflow_core::payment::PaymentIntent;
use ring::signature::{UnparsedPublicKey, ED25519};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalReceiptQuery {
    pub key: ExternalSubflowKey,
    pub role: ExternalReceiptRole,
    pub generation: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExternalReceiptStatement {
    pub query: ExternalReceiptQuery,
    pub part: ExternalSubflowPart,
    pub issued_unix_ms: u64,
    pub expires_unix_ms: u64,
}

impl ExternalReceiptStatement {
    /// Exact, domain-separated bytes for the service's Ed25519 signer.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        if let ExternalSubflowPart::Result(ExternalSubflowResult::Completed(value)) = &self.part {
            value
                .validate(Default::default())
                .map_err(|_| DurableError::Conflict)?;
        }
        serde_json::to_vec(&("parrot.workflow.external.v1", self)).map_err(json_error)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignedExternalReceipt {
    pub statement: ExternalReceiptStatement,
    pub signature: Vec<u8>,
}

#[async_trait]
pub trait ExternalReceiptLookup: Send + Sync {
    /// Read the original operation only. None means the receipt is not yet available.
    async fn lookup(
        &self,
        query: &ExternalReceiptQuery,
    ) -> Result<Option<SignedExternalReceipt>, DurableError>;
}

#[derive(Serialize, Deserialize)]
pub(super) struct Proof {
    generation: u64,
    issued_unix_ms: u64,
    expires_unix_ms: u64,
    signature: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Authority {
    public_key: Option<[u8; 32]>,
    generation: u64,
    proof: Option<Proof>,
}

impl Authority {
    fn new(key: [u8; 32]) -> Self {
        Self {
            public_key: Some(key),
            generation: 1,
            proof: None,
        }
    }
    fn fresh(&self, now: u64) -> bool {
        self.public_key.is_some()
            && self.proof.as_ref().is_some_and(|proof| {
                proof.generation == self.generation
                    && proof.issued_unix_ms <= now
                    && now < proof.expires_unix_ms
            })
    }
}

// Preserve the original authority representation for ordinary children.
// A payment has no top-level generation, so legacy readers fail closed.
#[derive(Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum ResultAuthority {
    Payment {
        intent: PaymentIntent,
        signer: Authority,
    },
    Ordinary(Authority),
}

#[cfg(test)]
#[test]
fn legacy_signer_roundtrips_but_cannot_decode_payment_guards() {
    use parrot_workflow_core::payment::PaymentAction;
    let old = serde_json::to_vec(&Authority::new([1; 32])).unwrap();
    let decoded: ResultAuthority = serde_json::from_slice(&old).unwrap();
    assert!(decoded.intent().is_none());
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), old);
    let guarded = ResultAuthority::Payment {
        intent: PaymentIntent {
            service: "payments".into(),
            merchant: "shop".into(),
            operation: "purchase".into(),
            currency: "EUR".into(),
            amount_minor: 100,
            action: PaymentAction::Capture,
        },
        signer: Authority::new([1; 32]),
    };
    let bytes = serde_json::to_vec(&guarded).unwrap();
    assert!(serde_json::from_slice::<Authority>(&bytes).is_err());
    let restored: ResultAuthority = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored.intent(), guarded.intent());
}

impl ResultAuthority {
    fn signer(&self) -> &Authority {
        match self {
            Self::Payment { signer, .. } | Self::Ordinary(signer) => signer,
        }
    }
    fn signer_mut(&mut self) -> &mut Authority {
        match self {
            Self::Payment { signer, .. } | Self::Ordinary(signer) => signer,
        }
    }
    fn intent(&self) -> Option<&PaymentIntent> {
        match self {
            Self::Payment { intent, .. } => Some(intent),
            Self::Ordinary(_) => None,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Policy {
    result: ResultAuthority,
    charge: Authority,
}

pub(super) fn same_binding(a: Option<&Policy>, b: Option<&Policy>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.result.intent() == b.result.intent()
                && a.result.signer().public_key == b.result.signer().public_key
                && a.charge.public_key == b.charge.public_key
        }
        _ => false,
    }
}

fn role_of(part: &ExternalSubflowPart) -> ExternalReceiptRole {
    match part {
        ExternalSubflowPart::Result(_) => ExternalReceiptRole::Result,
        ExternalSubflowPart::Charge { .. } => ExternalReceiptRole::Charge,
    }
}

impl Policy {
    pub(super) fn check_result(&self, result: &ExternalSubflowResult) -> Result<(), String> {
        if let Some(intent) = self.result.intent() {
            let ExternalSubflowResult::Completed(output) = result else {
                return Err("payment requires terminal ledger evidence".into());
            };
            intent.verify(output)?;
        }
        Ok(())
    }

    pub(super) fn complete(&self, now: u64) -> bool {
        self.result.signer().fresh(now) && self.charge.fresh(now)
    }

    pub(super) fn verify(
        &mut self,
        key: &ExternalSubflowKey,
        part: &ExternalSubflowPart,
        proof: Proof,
        now: u64,
        terminal: bool,
    ) -> Result<std::ops::Range<u64>, String> {
        let role = role_of(part);
        let authority = match role {
            ExternalReceiptRole::Result => self.result.signer_mut(),
            ExternalReceiptRole::Charge => &mut self.charge,
        };
        let public = authority.public_key.ok_or("external signer revoked")?;
        if proof.generation != authority.generation
            || proof.signature.len() != 64
            || proof.issued_unix_ms > now
            || proof.expires_unix_ms <= now
            || proof.expires_unix_ms - proof.issued_unix_ms > 300_000
        {
            return Err("invalid receipt freshness or generation".into());
        }
        let statement = ExternalReceiptStatement {
            query: ExternalReceiptQuery {
                key: key.clone(),
                role,
                generation: proof.generation,
            },
            part: part.clone(),
            issued_unix_ms: proof.issued_unix_ms,
            expires_unix_ms: proof.expires_unix_ms,
        };
        let bytes = statement.signing_bytes().map_err(db)?;
        UnparsedPublicKey::new(&ED25519, public)
            .verify(&bytes, &proof.signature)
            .map_err(|_| "invalid external receipt signature")?;
        let mut valid = proof.issued_unix_ms..proof.expires_unix_ms;
        if !terminal
            && authority
                .proof
                .as_ref()
                .is_none_or(|old| proof.expires_unix_ms > old.expires_unix_ms)
        {
            authority.proof = Some(proof);
        }
        // A terminal write relies on both stored proofs, including the one
        // delivered in an earlier transaction. A partial write only needs its own.
        if self.complete(now) {
            for signer in [self.result.signer(), &self.charge] {
                let saved = signer.proof.as_ref().ok_or("missing external proof")?;
                valid.start = valid.start.max(saved.issued_unix_ms);
                valid.end = valid.end.min(saved.expires_unix_ms);
            }
        }
        Ok(valid)
    }
}

impl PostgresWorkflowStore {
    /// Trusted control-plane operation. Pin different public keys for the two roles.
    pub async fn register_signed_external_subflow(
        &self,
        node: &str,
        budget_version: u64,
        keys: ExternalReceiptKeys,
    ) -> Result<SubflowRecord, DurableError> {
        if keys.result == keys.charge || keys.result == [0; 32] || keys.charge == [0; 32] {
            return Err(DurableError::Conflict);
        }
        self.register_external(
            node,
            budget_version,
            Some(Policy {
                result: ResultAuthority::Ordinary(Authority::new(keys.result)),
                charge: Authority::new(keys.charge),
            }),
        )
        .await
    }

    /// Register a payment or refund before dispatch. The result authority must
    /// attest the original ledger transaction in a completed payment receipt.
    /// Inconclusive outcomes remain unresolved, even with a valid cost proof.
    pub async fn register_payment_subflow(
        &self,
        node: &str,
        budget_version: u64,
        keys: ExternalReceiptKeys,
        intent: PaymentIntent,
    ) -> Result<SubflowRecord, DurableError> {
        intent.validate().map_err(|_| DurableError::Conflict)?;
        if keys.result == keys.charge || keys.result == [0; 32] || keys.charge == [0; 32] {
            return Err(DurableError::Conflict);
        }
        self.register_external(
            node,
            budget_version,
            Some(Policy {
                result: ResultAuthority::Payment {
                    intent,
                    signer: Authority::new(keys.result),
                },
                charge: Authority::new(keys.charge),
            }),
        )
        .await
    }

    /// Trusted key administration. None disables this role until explicitly reauthorized.
    pub async fn rotate_external_signer(
        &self,
        id: &str,
        role: ExternalReceiptRole,
        expected_generation: u64,
        replacement: Option<[u8; 32]>,
    ) -> Result<u64, DurableError> {
        let mut tx = self.store.pool.begin().await.map_err(sql_error)?;
        self.store
            .lock_run(&mut tx, &self.store.namespace().run_id)
            .await?;
        let (generation, revision) = self
            .change_locked::<Child, _>(&mut tx, "subflow", id, |row, receipt, _| {
                let child = row.as_mut().ok_or("missing child")?;
                self.check_child(id, &child.record, receipt.as_ref())?;
                if receipt.is_some() {
                    return Err("immutable external receipt".into());
                }
                let evidence = child
                    .external
                    .as_mut()
                    .ok_or("missing external settlement")?;
                let policy = evidence.signed.as_mut().ok_or("unsigned settlement")?;
                let (authority, other) = match role {
                    ExternalReceiptRole::Result => (policy.result.signer_mut(), &policy.charge),
                    ExternalReceiptRole::Charge => (&mut policy.charge, policy.result.signer()),
                };
                if expected_generation != authority.generation
                    || replacement == authority.public_key
                    || replacement.is_some_and(|k| k == [0; 32] || Some(k) == other.public_key)
                {
                    return Err("external key rotation conflict".into());
                }
                authority.generation = authority
                    .generation
                    .checked_add(1)
                    .ok_or("signer generation exhausted")?;
                authority.public_key = replacement;
                authority.proof = None;
                match role {
                    ExternalReceiptRole::Result => evidence.result = None,
                    ExternalReceiptRole::Charge => evidence.charge = None,
                }
                Ok(authority.generation)
            })
            .await
            .map_err(DurableError::Store)?;
        self.store
            .finish_write(tx, "subflow", id, revision.ok_or(DurableError::Conflict)?)
            .await?;
        Ok(generation)
    }

    pub async fn accept_signed_external_receipt(
        &self,
        receipt: SignedExternalReceipt,
    ) -> Result<SubflowRecord, DurableError> {
        let SignedExternalReceipt {
            statement,
            signature,
        } = receipt;
        if statement.query.role != role_of(&statement.part) {
            return Err(DurableError::Conflict);
        }
        self.accept_part(
            &statement.query.key,
            statement.part,
            Some(Proof {
                signature,
                generation: statement.query.generation,
                issued_unix_ms: statement.issued_unix_ms,
                expires_unix_ms: statement.expires_unix_ms,
            }),
        )
        .await
    }

    /// Derive missing receipts from the persisted step and settlement. Only
    /// committed Unknown operations are queried. Network I/O owns no run lock.
    pub async fn missing_external_receipts(
        &self,
    ) -> Result<Vec<ExternalReceiptQuery>, DurableError> {
        let ns = self.store.namespace();
        let mut tx = self.store.pool.begin().await.map_err(sql_error)?;
        self.store.lock_run(&mut tx, &ns.run_id).await?;
        let cp = self
            .store
            .prior_input_checkpoint(&mut tx, &ns.run_id)
            .await?;
        let mut missing = Vec::new();
        if cp.completed
            || !matches!(
                cp.status,
                CheckpointStatus::Unknown { .. } | CheckpointStatus::Waiting { .. }
            )
        {
            return Ok(missing);
        }
        for active in &cp.active_nodes {
            let ActiveNodeOutcome::Unknown {
                operation_id: id, ..
            } = &active.outcome
            else {
                continue;
            };
            if active.node.kind != parrot_workflow_core::SUBFLOW {
                continue;
            }
            self.validate_parent(&active.context)
                .map_err(DurableError::Store)?;
            let (_, revision) = self
                .change_locked::<Child, _>(&mut tx, "subflow", id, |row, receipt, now| {
                    let Some(child) = row else { return Ok(()) };
                    self.check_child(id, &child.record, receipt.as_ref())?;
                    let Some(evidence) = &child.external else {
                        return Ok(());
                    };
                    let Some(policy) = &evidence.signed else {
                        return Ok(());
                    };
                    if receipt.is_some() {
                        return Ok(());
                    }
                    let ctx = &active.context;
                    if child.record.parent_budget_version != ctx.state.version
                        || active.node.id != ctx.node_id
                        || child.record.parent_node_id != ctx.node_id
                        || id != &format!("{}/subflow/{}", ctx.run_id, ctx.node_id)
                        || evidence
                            .step
                            .as_ref()
                            .is_some_and(|step| step != &ctx.step_id)
                    {
                        return Err("external query identity mismatch".into());
                    }
                    for (role, auth) in [
                        (ExternalReceiptRole::Result, policy.result.signer()),
                        (ExternalReceiptRole::Charge, &policy.charge),
                    ] {
                        if auth.public_key.is_some() && !auth.fresh(now) {
                            missing.push(ExternalReceiptQuery {
                                key: ExternalSubflowKey {
                                    namespace: ns.clone(),
                                    child_run_id: id.clone(),
                                    parent_step_id: ctx.step_id.clone(),
                                    parent_budget_version: ctx.state.version,
                                },
                                role,
                                generation: auth.generation,
                            });
                        }
                    }
                    Ok(())
                })
                .await
                .map_err(DurableError::Store)?;
            if revision.is_some() {
                return Err(DurableError::Conflict);
            }
        }
        tx.rollback().await.map_err(sql_error)?;
        Ok(missing)
    }

    pub async fn reconcile_external_receipts(
        &self,
        source: &dyn ExternalReceiptLookup,
        timeout: std::time::Duration,
        stop: &CancellationHandle,
    ) -> Result<Vec<SubflowRecord>, DurableError> {
        self.lookup_receipts(source, timeout, stop, None).await
    }

    /// A leased supervisor needs one complete proof per checkpoint advance.
    /// Only read-only lookups overlap. All writes remain serialized.
    pub(in crate::postgres) async fn lookup_receipts(
        &self,
        source: &dyn ExternalReceiptLookup,
        timeout: std::time::Duration,
        stop: &CancellationHandle,
        until_ready: Option<u32>,
    ) -> Result<Vec<SubflowRecord>, DurableError> {
        use futures::StreamExt;
        if timeout.is_zero() {
            return Err(DurableError::Conflict);
        }
        let mut finished = Vec::new();
        if stop.is_cancelled() {
            return Ok(finished);
        }
        let width = until_ready.unwrap_or(1).clamp(1, 8) as usize;
        let queries = self.missing_external_receipts().await?;
        let mut lookups = futures::stream::iter(queries)
            .map(|query| async move {
                let response = tokio::time::timeout(timeout, source.lookup(&query))
                    .await
                    .unwrap_or_else(|_| Err(DurableError::Store("receipt lookup timeout".into())));
                (query, response)
            })
            .buffer_unordered(width);
        let mut first_error = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                next = lookups.next() => next,
            };
            let Some((query, reply)) = next else { break };
            if stop.is_cancelled() {
                break;
            }
            let result = match reply {
                Ok(None) => continue,
                Ok(Some(receipt)) if receipt.statement.query == query => {
                    self.accept_signed_external_receipt(receipt).await
                }
                Ok(Some(_)) => Err(DurableError::Conflict),
                Err(error) => Err(error),
            };
            match result {
                Ok(record) if record.status != SubflowStatus::Running => {
                    finished.push(record);
                    if until_ready.is_some() {
                        return Ok(finished);
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(finished), Err)
    }
}

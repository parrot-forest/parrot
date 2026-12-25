use crate::error::FsmError;
use crate::types::{RvValue, VarId};
use rand::rngs::OsRng;
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha20Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Unique coordinate identifying one random-variable draw inside a single micro-step.
///
/// Substream derivation keys on `DrawCoordinate`, ensuring short-circuit evaluation of compound
/// guards never perturbs draws of other random variables.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DrawCoordinate {
    pub machine_id: String,
    pub definition_version: String,
    pub instance_id: String,
    pub snapshot_version: u64,
    pub event_id: Option<String>,
    pub step_index: u32,
    pub var_id: VarId,
}

impl DrawCoordinate {
    fn feed_hasher(&self, hasher: &mut Sha256) {
        hasher.update(b"parrot-fsm:draw:v1:");
        hasher.update(self.machine_id.as_bytes());
        hasher.update([0]);
        hasher.update(self.definition_version.as_bytes());
        hasher.update([0]);
        hasher.update(self.instance_id.as_bytes());
        hasher.update([0]);
        hasher.update(self.snapshot_version.to_le_bytes());
        if let Some(eid) = &self.event_id {
            hasher.update([1]);
            hasher.update(eid.as_bytes());
        } else {
            hasher.update([0]);
        }
        hasher.update([0]);
        hasher.update(self.step_index.to_le_bytes());
        hasher.update(self.var_id.as_bytes());
    }
}

/// Pluggable random source for stochastic transitions and simulations.
pub trait RandomSource: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Derive a per-trial nonce (32 bytes) to isolate draws of a single micro-step.
    fn new_trial_nonce(&self) -> [u8; 32];

    /// Derive an independent ChaCha20 substream for `(trial_nonce, coord)`.
    fn substream(&self, trial_nonce: &[u8; 32], coord: &DrawCoordinate) -> ChaCha20Rng;

    /// Optional exact replay value (bypasses distribution sampling when present).
    fn replay_value(&self, _coord: &DrawCoordinate) -> Option<RvValue> {
        None
    }

    /// Optional fingerprint recorded into `DecisionRecord`.
    fn seed_fingerprint(&self, trial_nonce: &[u8; 32]) -> Option<String> {
        Some(hex_encode(&trial_nonce[..8]))
    }
}

/// Production default cryptographically secure random source.
///
/// Generates a fresh 256-bit OS nonce per micro-step and derives independent per-variable ChaCha20
/// substreams via SHA-256, providing cryptographic unpredictability plus full auditability.
#[derive(Debug, Default, Clone)]
pub struct CsprngSource;

impl CsprngSource {
    pub fn new() -> Self {
        Self
    }
}

impl RandomSource for CsprngSource {
    fn kind(&self) -> &'static str {
        "csprng"
    }

    fn new_trial_nonce(&self) -> [u8; 32] {
        let mut nonce = [0u8; 32];
        OsRng.fill_bytes(&mut nonce);
        nonce
    }

    fn substream(&self, trial_nonce: &[u8; 32], coord: &DrawCoordinate) -> ChaCha20Rng {
        let mut h = Sha256::new();
        h.update(trial_nonce);
        coord.feed_hasher(&mut h);
        let seed: [u8; 32] = h.finalize().into();
        ChaCha20Rng::from_seed(seed)
    }
}

/// Deterministically derived random source keyed by `(salt, machine_id, def_ver, instance_id,
/// version, event_id, step_index, var_id)`. Ideal for consistent bucketing & cross-node replay.
#[derive(Debug, Clone)]
pub struct DerivedDeterministicSource {
    salt: Vec<u8>,
}

impl DerivedDeterministicSource {
    pub fn new(salt: impl Into<Vec<u8>>) -> Self {
        Self { salt: salt.into() }
    }
}

impl RandomSource for DerivedDeterministicSource {
    fn kind(&self) -> &'static str {
        "derived"
    }

    fn new_trial_nonce(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"parrot-fsm:derived-salt:v1:");
        h.update(&self.salt);
        h.finalize().into()
    }

    fn substream(&self, trial_nonce: &[u8; 32], coord: &DrawCoordinate) -> ChaCha20Rng {
        let mut h = Sha256::new();
        h.update(trial_nonce);
        coord.feed_hasher(&mut h);
        let seed: [u8; 32] = h.finalize().into();
        ChaCha20Rng::from_seed(seed)
    }

    fn seed_fingerprint(&self, trial_nonce: &[u8; 32]) -> Option<String> {
        Some(format!("derived:{}", hex_encode(&trial_nonce[..8])))
    }
}

/// Reproducible seeded random source for unit tests, grey-box verification, and simulations.
#[derive(Debug, Clone)]
pub struct SeededSource {
    seed: u64,
}

impl SeededSource {
    pub fn new(seed: u64) -> Self {
        Self { seed }
    }
}

impl RandomSource for SeededSource {
    fn kind(&self) -> &'static str {
        "seeded"
    }

    fn new_trial_nonce(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"parrot-fsm:seeded:v1:");
        h.update(self.seed.to_le_bytes());
        h.finalize().into()
    }

    fn substream(&self, trial_nonce: &[u8; 32], coord: &DrawCoordinate) -> ChaCha20Rng {
        let mut h = Sha256::new();
        h.update(trial_nonce);
        coord.feed_hasher(&mut h);
        let seed: [u8; 32] = h.finalize().into();
        ChaCha20Rng::from_seed(seed)
    }

    fn seed_fingerprint(&self, _trial_nonce: &[u8; 32]) -> Option<String> {
        Some(format!("seed:{}", self.seed))
    }
}

/// Exact replay random source backed by a previously persisted `DecisionRecord`.
#[derive(Debug, Clone)]
pub struct ReplaySource {
    values: BTreeMap<VarId, RvValue>,
    fingerprint: Option<String>,
}

impl ReplaySource {
    pub fn from_record(record: &DecisionRecord) -> Self {
        let mut values = BTreeMap::new();
        for draw in &record.realizations {
            values.insert(draw.var_id.clone(), draw.value.clone());
        }
        Self {
            values,
            fingerprint: record.seed_fingerprint.clone(),
        }
    }

    pub fn from_values(values: BTreeMap<VarId, RvValue>) -> Self {
        Self {
            values,
            fingerprint: Some("replay:manual".into()),
        }
    }
}

impl RandomSource for ReplaySource {
    fn kind(&self) -> &'static str {
        "replay"
    }

    fn new_trial_nonce(&self) -> [u8; 32] {
        [0u8; 32]
    }

    fn substream(&self, _trial_nonce: &[u8; 32], coord: &DrawCoordinate) -> ChaCha20Rng {
        let mut h = Sha256::new();
        coord.feed_hasher(&mut h);
        ChaCha20Rng::from_seed(h.finalize().into())
    }

    fn replay_value(&self, coord: &DrawCoordinate) -> Option<RvValue> {
        self.values.get(&coord.var_id).cloned()
    }

    fn seed_fingerprint(&self, _trial_nonce: &[u8; 32]) -> Option<String> {
        self.fingerprint.clone()
    }
}

/// One realized draw inside a micro-step `DecisionRecord`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RealizedDraw {
    pub var_id: VarId,
    pub distribution_summary: String,
    pub value: RvValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probability_mass: Option<f64>,
}

/// Normalized branch probability recorded when evaluating a `StochasticBranchGroup`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvaluatedBranch {
    pub branch_id: String,
    pub target_state: String,
    pub eligible: bool,
    pub normalized_probability: f64,
}

/// Evaluation trace for one candidate transition rule in priority order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleEvalTrace {
    pub rule_id: String,
    pub priority: i32,
    pub matched: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Full auditable, replayable decision record for one stochastic micro-step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionRecord {
    pub step_index: u32,
    pub rng_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed_fingerprint: Option<String>,
    pub realizations: Vec<RealizedDraw>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub normalized_branches: Option<Vec<EvaluatedBranch>>,
    pub rule_trace: Vec<RuleEvalTrace>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chosen_transition_id: Option<String>,
}

/// Per-microstep shared sampling scope guaranteeing each RV is sampled at most once
/// across all competing logical rules (Kolmogorov consistency).
pub(crate) struct TrialScope<'a> {
    pub rng: &'a dyn RandomSource,
    pub trial_nonce: [u8; 32],
    pub machine_id: String,
    pub definition_version: String,
    pub instance_id: String,
    pub snapshot_version: u64,
    pub event_id: Option<String>,
    pub step_index: u32,
    pub realizations: BTreeMap<VarId, RvValue>,
    pub draw_log: Vec<RealizedDraw>,
    pub normalized_branches: Option<Vec<EvaluatedBranch>>,
    pub rule_trace: Vec<RuleEvalTrace>,
    pub sampled_any: bool,
}

impl<'a> TrialScope<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rng: &'a dyn RandomSource,
        machine_id: String,
        definition_version: String,
        instance_id: String,
        snapshot_version: u64,
        event_id: Option<String>,
        step_index: u32,
    ) -> Self {
        let trial_nonce = rng.new_trial_nonce();
        Self {
            rng,
            trial_nonce,
            machine_id,
            definition_version,
            instance_id,
            snapshot_version,
            event_id,
            step_index,
            realizations: BTreeMap::new(),
            draw_log: Vec::new(),
            normalized_branches: None,
            rule_trace: Vec::new(),
            sampled_any: false,
        }
    }

    pub fn coord_for(&self, var_id: &str) -> DrawCoordinate {
        DrawCoordinate {
            machine_id: self.machine_id.clone(),
            definition_version: self.definition_version.clone(),
            instance_id: self.instance_id.clone(),
            snapshot_version: self.snapshot_version,
            event_id: self.event_id.clone(),
            step_index: self.step_index,
            var_id: var_id.to_owned(),
        }
    }

    pub fn record_draw(&mut self, draw: RealizedDraw) {
        self.sampled_any = true;
        self.realizations
            .insert(draw.var_id.clone(), draw.value.clone());
        self.draw_log.push(draw);
    }

    pub fn draw_synthetic_u01(&mut self, var_id: &str) -> Result<f64, FsmError> {
        let coord = self.coord_for(var_id);
        if let Some(RvValue::Float(f)) = self.rng.replay_value(&coord) {
            self.sampled_any = true;
            return Ok(f);
        }
        let mut sub = self.rng.substream(&self.trial_nonce, &coord);
        let u = crate::distribution::next_unit_f64(&mut sub);
        self.sampled_any = true;
        Ok(u)
    }

    pub fn into_decision_record(
        self,
        chosen_transition_id: Option<String>,
    ) -> Option<DecisionRecord> {
        if !self.sampled_any && self.normalized_branches.is_none() {
            return None;
        }
        let seed_fingerprint = self.rng.seed_fingerprint(&self.trial_nonce);
        Some(DecisionRecord {
            step_index: self.step_index,
            rng_kind: self.rng.kind().to_owned(),
            seed_fingerprint,
            realizations: self.draw_log,
            normalized_branches: self.normalized_branches,
            rule_trace: self.rule_trace,
            chosen_transition_id,
        })
    }
}

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

// SPDX-License-Identifier: AGPL-3.0-only
use super::{error, ActorResult, ShardMigrationSnapshot, MAX_SHARD_MIGRATION_SNAPSHOT_BYTES};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

/// Per-process budget. Share one limiter across controllers in a fault domain.
/// A batch is never split, even when the store supports atomic batch writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShardMigrationLimits {
    pub max_concurrent: usize,
    pub bytes_per_second: u64,
    pub burst_bytes: u64,
}

impl Default for ShardMigrationLimits {
    fn default() -> Self {
        Self {
            max_concurrent: 1,
            bytes_per_second: MAX_SHARD_MIGRATION_SNAPSHOT_BYTES as u64,
            burst_bytes: MAX_SHARD_MIGRATION_SNAPSHOT_BYTES as u64,
        }
    }
}

impl ShardMigrationLimits {
    pub fn validate(&self) -> ActorResult<()> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&self.max_concurrent)
            || self.bytes_per_second == 0
            || self.burst_bytes == 0
        {
            return Err(error("invalid migration concurrency, rate or burst"));
        }
        Ok(())
    }

    pub fn from_json(source: &str) -> ActorResult<Self> {
        let value: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid migration limits: {e}")))?;
        value.validate()?;
        Ok(value)
    }

    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let value: Self =
            toml::from_str(source).map_err(|e| error(format!("invalid migration limits: {e}")))?;
        value.validate()?;
        Ok(value)
    }

    /// Serialize a validated migration budget as a deployment JSON document.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode migration limits JSON: {e}")))
    }

    /// Serialize a validated migration budget as a static TOML document.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode migration limits TOML: {e}")))
    }
}

#[cfg(feature = "scheme")]
impl ShardMigrationLimits {
    pub fn from_scheme(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid migration limits expression: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_sexp(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid migration limits datum: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme_datum(datum: &parrot_scheme::Datum) -> ActorResult<Self> {
        use super::policy::scheme::{fields, unsigned};
        let mut limits = Self::default();
        for (name, value) in fields(datum)? {
            let number = unsigned(value, &name)?;
            match name.as_str() {
                "max_concurrent" => {
                    limits.max_concurrent = usize::try_from(number)
                        .map_err(|_| error("migration concurrency overflows usize"))?
                }
                "bytes_per_second" => limits.bytes_per_second = number,
                "burst_bytes" => limits.burst_bytes = number,
                _ => return Err(error(format!("unknown migration limits field {name}"))),
            }
        }
        limits.validate()?;
        Ok(limits)
    }

    /// Serialize a validated migration budget as a portable Scheme alist.
    pub fn to_sexp(&self) -> ActorResult<String> {
        self.validate()?;
        Ok(format!(
            "((max-concurrent . {}) (bytes-per-second . {}) (burst-bytes . {}))",
            self.max_concurrent, self.bytes_per_second, self.burst_bytes
        ))
    }
}

const SCALE: u128 = 1_000_000_000;

struct Bucket {
    credit: u128,
    updated: Instant,
}

impl Bucket {
    fn debit(&mut self, now: Instant, cost: u128, rate: u128, cap: u128) -> Option<Duration> {
        let elapsed = now.saturating_duration_since(self.updated).as_nanos();
        self.credit = cap.min(self.credit.saturating_add(elapsed.saturating_mul(rate)));
        self.updated = now;
        if self.credit >= cost {
            self.credit -= cost;
            return None;
        }
        let nanos = (cost - self.credit).div_ceil(rate);
        Some(Duration::from_nanos(
            u64::try_from(nanos).unwrap_or(u64::MAX),
        ))
    }
}

/// Fail fast at the concurrency limit. Admitted batches share a FIFO byte
/// bucket. Cancellation releases the permit without reserving future credit.
#[derive(Clone)]
pub struct ShardMigrationLimiter {
    limits: ShardMigrationLimits,
    slots: Arc<Semaphore>,
    bucket: Arc<Mutex<Bucket>>,
}

impl ShardMigrationLimiter {
    pub fn new(limits: ShardMigrationLimits) -> ActorResult<Self> {
        limits.validate()?;
        Ok(Self {
            limits,
            slots: Arc::new(Semaphore::new(limits.max_concurrent)),
            bucket: Arc::new(Mutex::new(Bucket {
                credit: u128::from(limits.burst_bytes) * SCALE,
                updated: Instant::now(),
            })),
        })
    }

    pub(super) fn enter(&self) -> ActorResult<OwnedSemaphorePermit> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| error("shard migration concurrency limit reached"))
    }

    pub(super) fn bytes(&self, snapshots: &[ShardMigrationSnapshot]) -> ActorResult<u64> {
        snapshots.iter().try_fold(0u64, |total, snapshot| {
            total
                .checked_add(snapshot.payload.len() as u64)
                .filter(|n| *n <= self.limits.burst_bytes)
                .ok_or_else(|| error("snapshot batch exceeds migration burst budget"))
        })
    }

    // Never sleep on a rate limiter while holding a database route lock.
    #[cfg(feature = "postgres")]
    pub(super) fn try_charge_bytes(&self, bytes: u64) -> ActorResult<()> {
        if bytes > self.limits.burst_bytes {
            return Err(error("handoff exceeds migration burst budget"));
        }
        let mut bucket = self
            .bucket
            .try_lock()
            .map_err(|_| error("migration byte limiter busy"))?;
        if bucket
            .debit(
                Instant::now(),
                u128::from(bytes) * SCALE,
                u128::from(self.limits.bytes_per_second),
                u128::from(self.limits.burst_bytes) * SCALE,
            )
            .is_some()
        {
            return Err(error("migration byte rate limit reached"));
        }
        Ok(())
    }

    pub(super) async fn charge(&self, snapshots: &[ShardMigrationSnapshot]) -> ActorResult<()> {
        let cost = u128::from(self.bytes(snapshots)?) * SCALE;
        let rate = u128::from(self.limits.bytes_per_second);
        let cap = u128::from(self.limits.burst_bytes) * SCALE;
        let mut bucket = self.bucket.lock().await;
        while let Some(delay) = bucket.debit(Instant::now(), cost, rate, cap) {
            tokio::time::sleep(delay).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_limits_match_and_reject_invalid_configuration() {
        let limits = ShardMigrationLimits {
            max_concurrent: 2,
            bytes_per_second: 40,
            burst_bytes: 4,
        };
        assert_eq!(
            ShardMigrationLimits::from_toml(&toml::to_string(&limits).unwrap()).unwrap(),
            limits
        );
        assert_eq!(
            ShardMigrationLimits::from_json(&serde_json::to_string(&limits).unwrap()).unwrap(),
            limits
        );
        assert_eq!(
            ShardMigrationLimits::from_json(&limits.to_json().unwrap()).unwrap(),
            limits
        );
        assert_eq!(
            ShardMigrationLimits::from_toml(&limits.to_toml().unwrap()).unwrap(),
            limits
        );
        assert!(ShardMigrationLimits::from_toml("max_concurrent = 0").is_err());
        assert!(ShardMigrationLimits::from_json(r#"{"bytes_per_second":0}"#).is_err());
        #[cfg(feature = "scheme")]
        {
            assert_eq!(ShardMigrationLimits::from_scheme("(list (cons 'max-concurrent 2) (cons 'bytes-per-second (* 4 10)) (cons 'burst-bytes 4))").unwrap(), limits);
            assert_eq!(
                ShardMigrationLimits::from_sexp(
                    "((max-concurrent . 2) (bytes-per-second . 40) (burst-bytes . 4))"
                )
                .unwrap(),
                limits
            );
            assert_eq!(
                ShardMigrationLimits::from_sexp(&limits.to_sexp().unwrap()).unwrap(),
                limits
            );
            for invalid in [
                "((unknown . 1))",
                "((burst-bytes . 0))",
                "((max-concurrent . 1) (max_concurrent . 2))",
            ] {
                assert!(ShardMigrationLimits::from_sexp(invalid).is_err());
            }
        }
    }

    #[test]
    fn bucket_refills_without_rounding_or_exceeding_burst() {
        let start = Instant::now();
        let mut bucket = Bucket {
            credit: 0,
            updated: start,
        };
        let mut take =
            |ms| bucket.debit(start + Duration::from_millis(ms), 4 * SCALE, 40, 4 * SCALE);
        assert_eq!(take(99), Some(Duration::from_millis(1)));
        assert_eq!(take(100), None);
        assert_eq!(take(1000), None);
        assert_eq!(take(1000), Some(Duration::from_millis(100)));
    }

    #[tokio::test]
    async fn shared_budget_releases_slots_after_cancellation() {
        let limiter = ShardMigrationLimiter::new(ShardMigrationLimits {
            max_concurrent: 1,
            bytes_per_second: 1,
            burst_bytes: 4,
        })
        .unwrap();
        let batch = [ShardMigrationSnapshot::new("orders", "k", 1, 1, 2, vec![0; 4]).unwrap()];
        let clone = limiter.clone();
        limiter.charge(&batch).await.unwrap();
        let waiting = async {
            let _slot = clone.enter().unwrap();
            assert!(limiter.enter().is_err());
            clone.charge(&batch).await.unwrap();
        };
        tokio::select! {
            biased;
            () = waiting => panic!("exhausted byte budget admitted another batch"),
            () = std::future::ready(()) => {}
        }
        let _slot = limiter.enter().unwrap();
        assert!(limiter.bucket.try_lock().is_ok());
    }
}

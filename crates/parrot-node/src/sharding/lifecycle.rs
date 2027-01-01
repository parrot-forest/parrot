//! Optional lifecycle policy for managed shard entities.

use super::{error, ActorResult};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShardLifecyclePolicy {
    /// Idle duration before an entity becomes eligible for passivation.
    /// `None` preserves the historical manual-only lifecycle.
    pub idle_ttl_ms: Option<u64>,
    /// Bounded scan cadence for idle entities.
    pub scan_interval_ms: u64,
    /// Maximum entities retired by one scan.
    pub max_passivations_per_scan: usize,
}

impl Default for ShardLifecyclePolicy {
    fn default() -> Self {
        Self {
            idle_ttl_ms: None,
            scan_interval_ms: 1_000,
            max_passivations_per_scan: 16,
        }
    }
}

impl ShardLifecyclePolicy {
    pub fn disabled() -> Self {
        Self::default()
    }

    pub fn with_idle_ttl(mut self, ttl: Duration) -> Self {
        self.idle_ttl_ms = Some(ttl.as_millis().min(u128::from(u64::MAX)) as u64);
        self
    }

    /// Decode JSON configuration and apply lifecycle admission checks.
    pub fn from_json(source: &str) -> ActorResult<Self> {
        let policy: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid shard lifecycle JSON: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    /// Decode TOML configuration and apply lifecycle admission checks.
    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let policy: Self = toml::from_str(source)
            .map_err(|e| error(format!("invalid shard lifecycle TOML: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    /// Serialize a validated lifecycle policy as JSON.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard lifecycle JSON: {e}")))
    }

    /// Serialize a validated lifecycle policy as TOML.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard lifecycle TOML: {e}")))
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !(10..=60_000).contains(&self.scan_interval_ms)
            || !(1..=1_024).contains(&self.max_passivations_per_scan)
            || self
                .idle_ttl_ms
                .is_some_and(|ttl| ttl == 0 || ttl > 7 * 86_400_000)
        {
            return Err(error("invalid shard lifecycle policy"));
        }
        Ok(())
    }

    pub(crate) fn enabled(self) -> bool {
        self.idle_ttl_ms.is_some()
    }
}

#[cfg(feature = "scheme")]
impl ShardLifecyclePolicy {
    pub fn from_sexp(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid shard lifecycle datum: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid shard lifecycle expression: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme_datum(datum: &parrot_scheme::Datum) -> ActorResult<Self> {
        use super::policy::scheme::{fields, unsigned};
        let mut policy = Self::default();
        for (name, value) in fields(datum)? {
            match name.as_str() {
                "idle_ttl_ms" if matches!(value, parrot_scheme::Datum::Boolean(false)) => {}
                "idle_ttl_ms" => policy.idle_ttl_ms = Some(unsigned(value, &name)?),
                "scan_interval_ms" => policy.scan_interval_ms = unsigned(value, &name)?,
                "max_passivations_per_scan" => {
                    policy.max_passivations_per_scan = usize::try_from(unsigned(value, &name)?)
                        .map_err(|_| error("shard scan batch overflow"))?
                }
                _ => return Err(error(format!("unknown shard lifecycle field {name}"))),
            }
        }
        policy.validate()?;
        Ok(policy)
    }

    /// Serialize a validated lifecycle policy as a portable Scheme alist.
    pub fn to_sexp(&self) -> ActorResult<String> {
        self.validate()?;
        let idle = self
            .idle_ttl_ms
            .map_or_else(|| "#f".to_owned(), |value| value.to_string());
        Ok(format!(
            "((idle-ttl-ms . {}) (scan-interval-ms . {}) (max-passivations-per-scan . {}))",
            idle, self.scan_interval_ms, self.max_passivations_per_scan
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_is_the_compatibility_default() {
        assert!(!ShardLifecyclePolicy::default().enabled());
        assert!(ShardLifecyclePolicy::default().validate().is_ok());
    }

    #[test]
    fn invalid_limits_are_rejected() {
        let mut policy = ShardLifecyclePolicy {
            scan_interval_ms: 0,
            ..Default::default()
        };
        assert!(policy.validate().is_err());
        policy.scan_interval_ms = 1_000;
        policy.idle_ttl_ms = Some(0);
        assert!(policy.validate().is_err());
    }

    #[cfg(feature = "scheme")]
    #[test]
    fn scheme_is_a_first_class_lifecycle_input() {
        let policy = ShardLifecyclePolicy::from_sexp(
            "((idle-ttl-ms . 2000) (scan-interval-ms . 100) (max-passivations-per-scan . 4))",
        )
        .unwrap();
        assert_eq!(policy.idle_ttl_ms, Some(2_000));
        assert_eq!(policy.max_passivations_per_scan, 4);
        let source = "((idle_ttl_ms 2000) (scan_interval_ms 100) (max_passivations_per_scan 4))";
        assert_eq!(policy, ShardLifecyclePolicy::from_sexp(source).unwrap());
        assert_eq!(
            policy,
            ShardLifecyclePolicy::from_scheme(&format!("'{source}")).unwrap()
        );
        assert!(!ShardLifecyclePolicy::from_sexp("((idle-ttl-ms #f))")
            .unwrap()
            .enabled());
        for bad in [
            "#t",
            "((invalid 1))",
            "((idle_ttl_ms 5)(idle-ttl-ms 5))",
            "((scan_interval_ms #f))",
            "((max_passivations_per_scan -1))",
            "((idle-ttl-ms . 0))",
            "((idle_ttl_ms 1.0))",
            "((scan_interval-ms 100))",
            "((idle-ttl-ms 4 5))",
        ] {
            assert!(ShardLifecyclePolicy::from_sexp(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn lifecycle_limits_and_serde() {
        let policy = ShardLifecyclePolicy::default().with_idle_ttl(Duration::from_secs(7 * 86400));
        policy.validate().unwrap();
        assert_eq!(
            policy,
            toml::from_str::<ShardLifecyclePolicy>(&toml::to_string(&policy).unwrap()).unwrap()
        );
        assert_eq!(
            policy,
            serde_json::from_value::<ShardLifecyclePolicy>(serde_json::to_value(policy).unwrap())
                .unwrap()
        );
        assert_eq!(
            policy,
            ShardLifecyclePolicy::from_json(&policy.to_json().unwrap()).unwrap()
        );
        assert_eq!(
            policy,
            ShardLifecyclePolicy::from_toml(&policy.to_toml().unwrap()).unwrap()
        );
        assert!(policy.with_idle_ttl(Duration::MAX).validate().is_err());
        for n in [0, 1025] {
            assert!(ShardLifecyclePolicy {
                max_passivations_per_scan: n,
                ..policy
            }
            .validate()
            .is_err());
        }
    }

    #[cfg(feature = "scheme")]
    #[test]
    fn scheme_export_round_trips_enabled_and_disabled_lifecycle() {
        for policy in [
            ShardLifecyclePolicy::default(),
            ShardLifecyclePolicy::default().with_idle_ttl(Duration::from_secs(2)),
        ] {
            assert_eq!(
                policy,
                ShardLifecyclePolicy::from_sexp(&policy.to_sexp().unwrap()).unwrap()
            );
        }
    }
}

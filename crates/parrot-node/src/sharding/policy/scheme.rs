// SPDX-License-Identifier: AGPL-3.0-only
use super::{error, ActorResult, ShardConfig, ShardHostPolicy};
use crate::sharding::ShardNodePolicy;
use parrot_remote::sharding::HashRingAlgorithm;
use parrot_scheme::{parse_portable_sexpr, ConfigLoader, Datum};
use serde::de::{value::MapDeserializer, DeserializeOwned};
use serde::Deserialize;

impl ShardHostPolicy {
    /// Load a static Scheme alist without evaluating code.
    ///
    /// ```
    /// use parrot_node::sharding::{ShardConfig, ShardHostPolicy};
    /// let config = ShardConfig::new("orders", vec![], "directory", vec![]);
    /// let policy = ShardHostPolicy::from_sexp("((max-members . 8))", &config).unwrap();
    /// assert_eq!(policy.max_members, 8);
    /// ```
    pub fn from_sexp(source: &str, config: &ShardConfig) -> ActorResult<Self> {
        let datum = parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid shard policy datum: {e}")))?;
        Self::from_scheme_datum(&datum, config)
    }

    /// Evaluate a pure Scheme configuration at startup with the shared L1
    /// template. Use `from_sexp` for declarative data.
    ///
    /// ```
    /// use parrot_node::sharding::{ShardConfig, ShardHostPolicy};
    /// let config = ShardConfig::new("orders", vec![], "directory", vec![]);
    /// let source = "(list (cons 'max-members (* 2 4)))";
    /// assert_eq!(ShardHostPolicy::from_scheme(source, &config).unwrap().max_members, 8);
    /// ```
    pub fn from_scheme(source: &str, config: &ShardConfig) -> ActorResult<Self> {
        let datum = ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid shard policy expression: {e}")))?;
        Self::from_scheme_datum(&datum, config)
    }

    /// Decode a native alist from a host VM. Accept dotted pairs and
    /// two-element lists. Scheme uses hyphens, serde field names use underscores.
    pub fn from_scheme_datum(datum: &Datum, config: &ShardConfig) -> ActorResult<Self> {
        let policy = decode_host_policy(datum)?;
        policy.validate(config)?;
        Ok(policy)
    }

    /// Serialize a validated policy as a portable Scheme association list.
    pub fn to_sexp(&self, config: &ShardConfig) -> ActorResult<String> {
        self.validate(config)?;
        Ok(format!(
            "((max-members . {}) (vnodes-per-member . {}) \
(hash-seed . {}) (hash-algorithm . {}) \
(workers-per-supervisor . {}) (max-supervisors . {}) \
(authority-parallelism . {}) (observation-interval-ms . {}) \
(probe-dial-timeout-ms . {}) (probe-parallelism . {}) \
(probe-failure-threshold . {}))",
            self.max_members,
            self.vnodes_per_member,
            self.hash_seed,
            match self.hash_algorithm {
                HashRingAlgorithm::Fnv1aSplitMix64 => "fnv1a-split-mix64",
                HashRingAlgorithm::Sha256 => "sha256",
            },
            self.workers_per_supervisor,
            self.max_supervisors,
            self.authority_parallelism,
            self.observation_interval_ms,
            self.probe_dial_timeout_ms,
            self.probe_parallelism,
            self.probe_failure_threshold
        ))
    }
}

fn decode_host_policy(datum: &Datum) -> ActorResult<ShardHostPolicy> {
    let entries = fields(datum)?;
    let mut numeric = Vec::new();
    let mut algorithm = None;
    for (name, value) in entries {
        if name == "hash_algorithm" {
            let text = match value {
                Datum::Symbol(text) | Datum::String(text) => text.as_str(),
                _ => return Err(error("expected a hash algorithm name")),
            };
            algorithm = Some(match text {
                "fnv1a-split-mix64" | "fnv1a" => HashRingAlgorithm::Fnv1aSplitMix64,
                "sha256" => HashRingAlgorithm::Sha256,
                _ => return Err(error(format!("unsupported shard hash algorithm {text}"))),
            });
        } else {
            numeric.push((name, unsigned(value, "shard policy field")?));
        }
    }
    let map = MapDeserializer::<_, serde::de::value::Error>::new(numeric.into_iter());
    let mut policy = ShardHostPolicy::deserialize(map)
        .map_err(|e| error(format!("invalid shard host policy: {e}")))?;
    if let Some(algorithm) = algorithm {
        policy.hash_algorithm = algorithm;
    }
    Ok(policy)
}

impl ShardNodePolicy {
    /// Decode a static node budget without evaluating code.
    pub fn from_sexp(source: &str) -> ActorResult<Self> {
        let datum = parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid shard policy datum: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    /// Evaluate a pure Scheme budget using the shared L1 template.
    pub fn from_scheme(source: &str) -> ActorResult<Self> {
        let datum = ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid shard policy expression: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme_datum(datum: &Datum) -> ActorResult<Self> {
        let policy: Self = decode(datum)?;
        policy.validate()?;
        Ok(policy)
    }
}

fn decode<T: DeserializeOwned>(datum: &Datum) -> ActorResult<T> {
    let fields = fields(datum)?
        .into_iter()
        .map(|(name, value)| unsigned(value, &name).map(|n| (name, n)))
        .collect::<ActorResult<Vec<_>>>()?;
    let map = MapDeserializer::<_, serde::de::value::Error>::new(fields.into_iter());
    T::deserialize(map).map_err(|e| error(format!("invalid shard policy: {e}")))
}

pub(in crate::sharding) fn unsigned(value: &Datum, name: &str) -> ActorResult<u64> {
    match value {
        Datum::Number(n) => n.as_integer().ok().and_then(|i| u64::try_from(i).ok()),
        _ => None,
    }
    .ok_or_else(|| error(format!("expected a nonnegative integer for {name}")))
}

pub(in crate::sharding) fn fields(
    datum: &Datum,
) -> ActorResult<std::collections::BTreeMap<String, &Datum>> {
    let Datum::List(entries, None) = datum else {
        return Err(error("shard policy must be a proper association list"));
    };
    let mut fields = std::collections::BTreeMap::new();
    for entry in entries {
        let Datum::List(items, tail) = entry else {
            return Err(error("expected a shard policy pair"));
        };
        let (key, value) = match (items.as_slice(), tail.as_deref()) {
            ([key], Some(value)) | ([key, value], None) => (key, value),
            _ => return Err(error("expected one value per shard policy field")),
        };
        let (Datum::Symbol(name) | Datum::String(name)) = key else {
            return Err(error("expected a shard policy field name"));
        };
        if name.contains('-') && name.contains('_') {
            return Err(error("mixed separators in shard policy field name"));
        }
        if fields.insert(name.replace('-', "_"), value).is_some() {
            return Err(error(format!("duplicate shard policy field {name}")));
        }
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheme_export_round_trips_as_data() {
        let config = ShardConfig::new("orders", Vec::new(), "directory", Vec::new());
        let policy = ShardHostPolicy {
            max_members: 8,
            vnodes_per_member: 32,
            ..Default::default()
        };
        let source = policy.to_sexp(&config).unwrap();
        let loaded = ShardHostPolicy::from_sexp(&source, &config).unwrap();
        assert_eq!(loaded, policy);
    }

    #[test]
    fn node_budget_export_round_trips_all_supported_formats() {
        let policy = ShardNodePolicy {
            max_entities: 8,
            max_inflight: 16,
            max_supervisors: 2,
            max_inflight_bytes: 1_024,
            max_key_items: 8,
            max_key_bytes: 256,
            max_memory_bytes: 10_000,
            reserved_bytes: 100,
            resident_bytes: 100,
            activation_bytes: 100,
        };
        assert_eq!(
            ShardNodePolicy::from_json(&policy.to_json().unwrap()).unwrap(),
            policy
        );
        assert_eq!(
            ShardNodePolicy::from_toml(&policy.to_toml().unwrap()).unwrap(),
            policy
        );
        assert_eq!(
            ShardNodePolicy::from_sexp(&policy.to_sexp().unwrap()).unwrap(),
            policy
        );
        assert!(ShardNodePolicy::from_json(
            "{\"max_entities\": 0, \"max_inflight\": 1, \"max_supervisors\": 1, \"max_inflight_bytes\": 1, \"max_key_items\": 1, \"max_key_bytes\": 1, \"max_memory_bytes\": 1, \"reserved_bytes\": 0, \"resident_bytes\": 1, \"activation_bytes\": 1}"
        )
        .is_err());
    }
}

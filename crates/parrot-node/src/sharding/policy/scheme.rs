// SPDX-License-Identifier: AGPL-3.0-only
use super::{error, ActorResult, ShardConfig, ShardHostPolicy};
use crate::sharding::ShardNodePolicy;
use parrot_scheme::{parse_portable_sexpr, ConfigLoader, Datum};
use serde::de::{value::MapDeserializer, DeserializeOwned};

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
        let policy: Self = decode(datum)?;
        policy.validate(config)?;
        Ok(policy)
    }

    /// Serialize a validated policy as a portable Scheme association list.
    pub fn to_sexp(&self, config: &ShardConfig) -> ActorResult<String> {
        self.validate(config)?;
        Ok(format!(
            "((max-members . {}) (vnodes-per-member . {}) \
(hash-seed . {}) \
(workers-per-supervisor . {}) (max-supervisors . {}) \
(authority-parallelism . {}) (observation-interval-ms . {}) \
(probe-dial-timeout-ms . {}) (probe-parallelism . {}) \
(probe-failure-threshold . {}))",
            self.max_members,
            self.vnodes_per_member,
            self.hash_seed,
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
}

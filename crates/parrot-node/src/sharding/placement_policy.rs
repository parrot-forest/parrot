// SPDX-License-Identifier: AGPL-3.0-only
//! Operator-provided placement constraints. The host authenticates descriptors
//! before supplying them. Reachability observations cannot grant capabilities.
use super::{error, segment, ActorResult, Command, NodeAddr, Placement, ShardRouter};
use std::collections::{BTreeMap, BTreeSet};

fn now_ms() -> Option<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| d.as_millis().try_into().ok())
}

pub(super) fn expired(expires_at_ms: u64) -> bool {
    now_ms().is_none_or(|now| now >= expires_at_ms)
}

impl ShardRouter {
    /// Apply a complete, authenticated deployment revision. Start with empty
    /// membership for a restricted family. An empty selection drains the
    /// family. The earliest selected expiry stops admission until refreshed.
    pub async fn update_trusted_members(
        &self,
        revision: u64,
        policy: &ShardPlacementPolicy,
        configured: &[NodeAddr],
        descriptors: &[ShardNodeDescriptor],
        observations: &[ShardNodeObservation],
    ) -> ActorResult<()> {
        let (expected, layout) = {
            let current = self.0.placement.read().unwrap_or_else(|e| e.into_inner());
            if current.trusted.is_some_and(|(old, _)| old >= revision) {
                return Err(error("stale trusted placement revision"));
            }
            (current.routes.clone(), current.layout.clone())
        };
        let selected = policy.select(
            revision,
            configured,
            descriptors,
            observations,
            now_ms().ok_or_else(|| error("invalid shard placement clock"))?,
        )?;
        let expires = descriptors
            .iter()
            .filter(|d| selected.contains(&d.address))
            .map(|d| d.expires_at_ms)
            .min()
            .unwrap_or(u64::MAX);
        let mut replacement = Placement::new(
            selected,
            &self.0.remote,
            self.0.membership,
            self.0.policy,
            layout,
        )
        .await?;
        replacement.trusted = Some((revision, expires));
        self.0
            .control(|tx| Command::Rebalance(expected, replacement, tx), false)
            .await
    }

    pub fn trusted_placement_revision(&self) -> Option<u64> {
        self.0
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .trusted
            .map(|(revision, _)| revision)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardNodeDescriptor {
    pub address: NodeAddr,
    pub incarnation: u64,
    pub revision: u64,
    pub expires_at_ms: u64,
    pub pool: String,
    pub zone: String,
    pub capabilities: Vec<String>,
    pub capacity: u64,
}

#[derive(Clone, Debug)]
pub struct ShardNodeObservation {
    pub address: NodeAddr,
    pub incarnation: u64,
    pub healthy: bool,
    pub available: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardPlacementPolicy {
    pub required_pool: String,
    #[serde(default)]
    pub required_capabilities: Vec<String>,
    #[serde(default)]
    pub preferred_zone: Option<String>,
    pub min_capacity: u64,
    pub max_members: usize,
    /// Minimum number of distinct failure domains represented by the selected
    /// members. A value of one preserves the historical placement behavior.
    #[serde(default = "default_min_distinct_zones")]
    pub min_distinct_zones: usize,
}

const fn default_min_distinct_zones() -> usize {
    1
}

fn labels(values: &[String]) -> bool {
    values.len() <= 64
        && values.iter().all(|v| segment(v, 128))
        && values.iter().collect::<BTreeSet<_>>().len() == values.len()
}

impl ShardPlacementPolicy {
    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.required_pool, 128)
            || !labels(&self.required_capabilities)
            || self
                .preferred_zone
                .as_ref()
                .is_some_and(|z| !segment(z, 128))
            || self.min_capacity == 0
            || !(1..=64).contains(&self.max_members)
            || self.min_distinct_zones == 0
            || self.min_distinct_zones > self.max_members
        {
            return Err(error("invalid shard placement policy"));
        }
        Ok(())
    }

    pub fn from_json(source: &str) -> ActorResult<Self> {
        let value: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid placement policy: {e}")))?;
        value.validate()?;
        Ok(value)
    }

    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let value: Self =
            toml::from_str(source).map_err(|e| error(format!("invalid placement policy: {e}")))?;
        value.validate()?;
        Ok(value)
    }

    /// Serialize a validated placement policy as JSON.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode placement policy JSON: {e}")))
    }

    /// Serialize a validated placement policy as TOML.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode placement policy TOML: {e}")))
    }

    /// Preview a single revision published by the trusted deployment service.
    /// Empty results are intentional and mean no traffic may be admitted.
    pub fn select(
        &self,
        revision: u64,
        configured: &[NodeAddr],
        descriptors: &[ShardNodeDescriptor],
        observations: &[ShardNodeObservation],
        now_ms: u64,
    ) -> ActorResult<Vec<NodeAddr>> {
        self.validate()?;
        if revision == 0
            || configured.len() > 64
            || descriptors.len() > 64
            || observations.len() > 64
        {
            return Err(error("invalid shard placement revision or candidate count"));
        }
        let mut members = BTreeMap::new();
        for address in configured {
            if !address.identity_is_explicit
                || parrot_config::endpoint::validate_node_id(&address.node_id).is_err()
                || members.insert(&address.node_id, address).is_some()
            {
                return Err(error("invalid or duplicate configured placement identity"));
            }
        }
        let mut health = BTreeMap::new();
        for obs in observations {
            if health.insert(&obs.address.node_id, obs).is_some() {
                return Err(error("ambiguous placement observation"));
            }
        }
        let mut seen = BTreeSet::new();
        let mut ranked = Vec::new();
        for node in descriptors {
            let id = &node.address.node_id;
            if !seen.insert(id)
                || !node.address.identity_is_explicit
                || node.incarnation == 0
                || node.revision != revision
                || !segment(&node.pool, 128)
                || !segment(&node.zone, 128)
                || !labels(&node.capabilities)
            {
                return Err(error("invalid, mixed or duplicate placement descriptor"));
            }
            let Some(obs) = health.get(id) else { continue };
            let available = node.capacity.min(obs.available);
            if members.get(id) != Some(&&node.address)
                || obs.address != node.address
                || obs.incarnation != node.incarnation
                || !obs.healthy
                || node.expires_at_ms <= now_ms
                || node.pool != self.required_pool
                || available < self.min_capacity
                || !self
                    .required_capabilities
                    .iter()
                    .all(|c| node.capabilities.contains(c))
            {
                continue;
            }
            let preferred = self.preferred_zone.as_ref() == Some(&node.zone);
            ranked.push((
                !preferred,
                std::cmp::Reverse(available),
                id,
                node.zone.as_str(),
                &node.address,
            ));
        }
        ranked.sort_unstable_by_key(|(other, capacity, id, _, _)| (*other, *capacity, *id));
        if ranked.is_empty() {
            return Ok(Vec::new());
        }
        let mut selected = Vec::with_capacity(self.max_members);
        let mut zones = BTreeSet::new();
        for (_, _, _, zone, address) in &ranked {
            if zones.len() >= self.min_distinct_zones {
                break;
            }
            if zones.insert(*zone) {
                selected.push((*address).clone());
            }
        }
        if zones.len() < self.min_distinct_zones {
            return Err(error(format!(
                "placement requires {} distinct zones, found {}",
                self.min_distinct_zones,
                zones.len()
            )));
        }
        for (_, _, _, _, address) in ranked {
            if selected.len() == self.max_members {
                break;
            }
            if !selected.iter().any(|existing| existing == address) {
                selected.push(address.clone());
            }
        }
        Ok(selected)
    }
}

#[cfg(feature = "scheme")]
impl ShardPlacementPolicy {
    pub fn from_sexp(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid placement datum: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid placement expression: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme_datum(datum: &parrot_scheme::Datum) -> ActorResult<Self> {
        use super::policy::scheme::{fields, unsigned};
        use parrot_scheme::Datum;
        fn label(datum: &Datum) -> ActorResult<String> {
            match datum {
                Datum::String(s) | Datum::Symbol(s) => Ok(s.to_string()),
                _ => Err(error("expected placement label")),
            }
        }
        let mut value = Self {
            required_pool: String::new(),
            required_capabilities: vec![],
            preferred_zone: None,
            min_capacity: 0,
            max_members: 0,
            min_distinct_zones: default_min_distinct_zones(),
        };
        for (name, field) in fields(datum)? {
            match name.as_str() {
                "required_pool" => value.required_pool = label(field)?,
                "preferred_zone" => {
                    value.preferred_zone = match field {
                        Datum::Boolean(false) => None,
                        _ => Some(label(field)?),
                    }
                }
                "required_capabilities" => {
                    let Datum::List(entries, None) = field else {
                        return Err(error("expected capability list"));
                    };
                    value.required_capabilities =
                        entries.iter().map(label).collect::<ActorResult<_>>()?;
                }
                "min_capacity" => value.min_capacity = unsigned(field, &name)?,
                "max_members" => {
                    value.max_members = usize::try_from(unsigned(field, &name)?)
                        .map_err(|_| error("placement member count overflows usize"))?
                }
                "min_distinct_zones" => {
                    value.min_distinct_zones = usize::try_from(unsigned(field, &name)?)
                        .map_err(|_| error("placement zone count overflows usize"))?
                }
                _ => return Err(error(format!("unknown placement policy field {name}"))),
            }
        }
        value.validate()?;
        Ok(value)
    }

    /// Serialize a validated placement policy as a portable Scheme alist.
    pub fn to_sexp(&self) -> ActorResult<String> {
        self.validate()?;
        let capabilities = self
            .required_capabilities
            .iter()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let zone = self.preferred_zone.as_deref().map_or("#f", |value| value);
        Ok(format!(
            "((required-pool . {}) (preferred-zone . {}) (required-capabilities ({})) (min-capacity . {}) (max-members . {}) (min-distinct-zones . {}))",
            self.required_pool,
            zone,
            capabilities,
            self.min_capacity,
            self.max_members,
            self.min_distinct_zones
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ShardPlacementPolicy {
        ShardPlacementPolicy {
            required_pool: "private".into(),
            required_capabilities: vec!["compute".into()],
            preferred_zone: Some("east".into()),
            min_capacity: 2,
            max_members: 2,
            min_distinct_zones: 1,
        }
    }

    #[test]
    fn eligibility_precedes_zone_and_capacity_preferences() {
        let routes: Vec<_> = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]
            .into_iter()
            .map(NodeAddr::mem)
            .collect();
        let mut nodes: Vec<_> = routes
            .iter()
            .map(|address| ShardNodeDescriptor {
                address: address.clone(),
                incarnation: 3,
                revision: 8,
                expires_at_ms: 100,
                pool: "private".into(),
                zone: "east".into(),
                capabilities: vec!["compute".into()],
                capacity: 50,
            })
            .collect();
        let mut obs: Vec<_> = routes
            .iter()
            .map(|address| ShardNodeObservation {
                address: address.clone(),
                incarnation: 3,
                healthy: true,
                available: 50,
            })
            .collect();
        nodes[0].zone = "west".into();
        nodes[1].pool = "other".into();
        nodes[2].capabilities.clear();
        nodes[3].expires_at_ms = 99;
        nodes[4].capacity = 1;
        obs[5].incarnation = 4;
        obs[6].healthy = false;
        obs[7].address.addr.set_port(99);
        obs[8].available = 2;
        obs[9].available = 5;
        let selected = vec![routes[9].clone(), routes[8].clone()];
        assert_eq!(
            policy().select(8, &routes, &nodes, &obs, 99).unwrap(),
            selected
        );
        nodes.reverse();
        assert_eq!(
            policy().select(8, &routes, &nodes, &obs, 99).unwrap(),
            selected
        );
        assert!(policy()
            .select(8, &routes, &nodes, &obs, 100)
            .unwrap()
            .is_empty());
        assert!(policy().select(9, &routes, &nodes, &obs, 99).is_err());
        obs.push(obs[0].clone());
        assert!(policy().select(8, &routes, &nodes, &obs, 99).is_err());
    }

    #[test]
    fn selection_satisfies_minimum_distinct_zones() {
        let routes: Vec<_> = ["a", "b", "c"].into_iter().map(NodeAddr::mem).collect();
        let descriptors: Vec<_> = routes
            .iter()
            .enumerate()
            .map(|(index, address)| ShardNodeDescriptor {
                address: address.clone(),
                incarnation: 1,
                revision: 1,
                expires_at_ms: 100,
                pool: "private".into(),
                zone: if index == 0 { "east" } else { "west" }.into(),
                capabilities: vec!["compute".into()],
                capacity: 10,
            })
            .collect();
        let observations: Vec<_> = routes
            .iter()
            .map(|address| ShardNodeObservation {
                address: address.clone(),
                incarnation: 1,
                healthy: true,
                available: 10,
            })
            .collect();
        let policy = ShardPlacementPolicy {
            min_distinct_zones: 2,
            ..policy()
        };
        let selected = policy
            .select(1, &routes, &descriptors, &observations, 99)
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert_ne!(descriptors[0].address, descriptors[1].address);
        assert!(selected.contains(&descriptors[0].address));
        assert!(selected
            .iter()
            .any(|address| address == &descriptors[1].address));
    }

    #[test]
    fn selection_rejects_insufficient_distinct_zones() {
        let routes: Vec<_> = ["a", "b"].into_iter().map(NodeAddr::mem).collect();
        let descriptors: Vec<_> = routes
            .iter()
            .map(|address| ShardNodeDescriptor {
                address: address.clone(),
                incarnation: 1,
                revision: 1,
                expires_at_ms: 100,
                pool: "private".into(),
                zone: "east".into(),
                capabilities: vec!["compute".into()],
                capacity: 10,
            })
            .collect();
        let observations: Vec<_> = routes
            .iter()
            .map(|address| ShardNodeObservation {
                address: address.clone(),
                incarnation: 1,
                healthy: true,
                available: 10,
            })
            .collect();
        let policy = ShardPlacementPolicy {
            min_distinct_zones: 2,
            ..policy()
        };
        assert!(policy
            .select(1, &routes, &descriptors, &observations, 99)
            .is_err());
    }

    #[test]
    fn legacy_json_and_toml_default_to_one_zone() {
        let json = r#"{"required_pool":"private","min_capacity":2,"max_members":2}"#;
        assert_eq!(
            ShardPlacementPolicy::from_json(json)
                .unwrap()
                .min_distinct_zones,
            1
        );
        let toml = "required_pool = \"private\"\nmin_capacity = 2\nmax_members = 2\n";
        assert_eq!(
            ShardPlacementPolicy::from_toml(toml)
                .unwrap()
                .min_distinct_zones,
            1
        );
    }

    #[cfg(feature = "scheme")]
    #[test]
    fn placement_configuration_equivalence() {
        let expected = policy();
        let datum = "((required-pool private) (preferred-zone east) (required-capabilities (compute)) (min-capacity 2) (max-members 2))";
        assert_eq!(ShardPlacementPolicy::from_sexp(datum).unwrap(), expected);
        assert_eq!(
            ShardPlacementPolicy::from_scheme(&format!("'{datum}")).unwrap(),
            expected
        );
        assert_eq!(
            ShardPlacementPolicy::from_json(&serde_json::to_string(&expected).unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardPlacementPolicy::from_toml(&toml::to_string(&expected).unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardPlacementPolicy::from_json(&expected.to_json().unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardPlacementPolicy::from_toml(&expected.to_toml().unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardPlacementPolicy::from_sexp(&expected.to_sexp().unwrap()).unwrap(),
            expected
        );
        let without_zone = ShardPlacementPolicy {
            preferred_zone: None,
            ..expected
        };
        assert_eq!(
            ShardPlacementPolicy::from_sexp(&without_zone.to_sexp().unwrap()).unwrap(),
            without_zone
        );
        let legacy = "((required-pool private) (preferred-zone #f) (required-capabilities ()) (min-capacity 2) (max-members 2))";
        assert_eq!(
            ShardPlacementPolicy::from_sexp(legacy)
                .unwrap()
                .min_distinct_zones,
            1
        );
        assert!(ShardPlacementPolicy::from_sexp("((required-pool private))").is_err());
    }
}

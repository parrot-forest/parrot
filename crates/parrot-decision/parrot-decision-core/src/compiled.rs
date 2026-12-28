//! Immutable execution order and equality candidates for the rule evaluator.
use super::*;
use std::cell::OnceCell;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Null,
    Bool(bool),
    Integer(i64),
    Number(u64),
    Text(String),
}
impl Key {
    fn of(value: &OrchestrationValue) -> Option<Self> {
        Some(match value {
            OrchestrationValue::Null => Self::Null,
            OrchestrationValue::Bool(v) => Self::Bool(*v),
            OrchestrationValue::Integer(v) => Self::Integer(*v),
            OrchestrationValue::Number(v) if v.is_finite() => {
                Self::Number(if *v == 0.0 { 0 } else { v.to_bits() })
            }
            OrchestrationValue::Text(v) => Self::Text(v.clone()),
            _ => return None,
        })
    }
}

#[derive(Default)]
struct PathIndex {
    segments: Vec<String>,
    buckets: BTreeMap<Key, usize>,
}
struct Guard {
    path: usize,
    bucket: usize,
    conjunction: bool,
}
struct Index {
    references: RuleLookup,
    declared: Vec<usize>,
    priority: Vec<usize>,
    specific: Vec<usize>,
    paths: Vec<PathIndex>,
    guards: Vec<Option<Guard>>,
}

impl Index {
    fn new(rules: &[Rule]) -> Self {
        let mut paths = Vec::new();
        let mut ids = BTreeMap::new();
        let guards = rules
            .iter()
            .map(|r| {
                let (first, conjunction) = match &r.predicate {
                    Predicate::All(parts) => (parts.first()?, true),
                    p => (p, false),
                };
                let Predicate::Equals { path, value } = first else {
                    return None;
                };
                let key = Key::of(value)?;
                let id = *ids.entry(path).or_insert_with(|| {
                    let id = paths.len();
                    let segments = if path.is_empty() {
                        Vec::new()
                    } else {
                        path.split('.').map(str::to_owned).collect()
                    };
                    paths.push(PathIndex {
                        segments,
                        ..Default::default()
                    });
                    id
                });
                let buckets = &mut paths[id].buckets;
                let next = buckets.len();
                let bucket = *buckets.entry(key).or_insert(next);
                Some(Guard {
                    path: id,
                    bucket,
                    conjunction,
                })
            })
            .collect();
        let declared: Vec<_> = (0..rules.len()).collect();
        let mut priority = declared.clone();
        priority.sort_by(|&a, &b| {
            rules[b]
                .priority
                .cmp(&rules[a].priority)
                .then_with(|| rules[a].id.cmp(&rules[b].id))
        });
        let mut specific = priority.clone();
        specific
            .sort_by_cached_key(|&i| std::cmp::Reverse(predicate_specificity(&rules[i].predicate)));
        Self {
            references: RuleLookup::new(rules),
            declared,
            priority,
            specific,
            paths,
            guards,
        }
    }
}

// Resolve a path only when the rule would consume budget. An absent value
// is Unknown, so All must still visit later predicates on that path.
struct Candidates<'a> {
    index: &'a Index,
    rules: &'a [Rule],
    input: &'a OrchestrationValue,
    resolved: Vec<OnceCell<Option<Option<usize>>>>,
}
impl Candidates<'_> {
    fn matches(
        &self,
        i: usize,
        rule: &Rule,
        remaining: &mut usize,
        depth: usize,
    ) -> Result<bool, DecisionError> {
        let Some(guard) = &self.index.guards[i] else {
            return Ok(predicate_matches_budget(
                &rule.predicate,
                self.input,
                0,
                remaining,
                depth,
                Some((&self.index.references, self.rules)),
            )? == Some(true));
        };
        let cost = if guard.conjunction { 2 } else { 1 };
        *remaining = remaining
            .checked_sub(cost)
            .ok_or(DecisionError::PredicateBudgetExceeded)?;
        let bucket = self.resolved[guard.path].get_or_init(|| {
            let path = &self.index.paths[guard.path];
            let mut value = self.input;
            for segment in &path.segments {
                let OrchestrationValue::Map(map) = value else {
                    return None;
                };
                value = map.get(segment)?;
            }
            Some(Key::of(value).and_then(|key| path.buckets.get(&key).copied()))
        });
        let hit = *bucket == Some(Some(guard.bucket));
        if !guard.conjunction || (bucket.is_some() && !hit) {
            return Ok(hit);
        }
        let Predicate::All(parts) = &rule.predicate else {
            unreachable!()
        };
        let mut matched = hit;
        for predicate in &parts[1..] {
            match predicate_matches_budget(
                predicate,
                self.input,
                1,
                remaining,
                depth,
                Some((&self.index.references, self.rules)),
            )? {
                Some(false) => return Ok(false),
                None => matched = false,
                Some(true) => {}
            }
        }
        Ok(matched)
    }
}

#[derive(Clone)]
pub struct CompiledRuleSet {
    rules: Arc<RuleSet>,
    digest: String,
    index: Arc<Index>,
}
impl CompiledRuleSet {
    pub fn compile(rules: RuleSet, schemas: &SchemaRegistry) -> Result<Self, DecisionError> {
        let digest = rules.canonical_digest_with_registry(schemas)?;
        let index = Arc::new(Index::new(&rules.rules));
        Ok(Self {
            rules: Arc::new(rules),
            digest,
            index,
        })
    }
    pub fn rules(&self) -> &Arc<RuleSet> {
        &self.rules
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn indexed_paths(&self) -> usize {
        self.index.paths.len()
    }
    pub fn evaluate(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        nodes: usize,
        depth: usize,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionResult, DecisionError> {
        let order = match strategy {
            ConflictStrategy::FirstMatch => &self.index.declared,
            ConflictStrategy::MostSpecific => &self.index.specific,
            _ => &self.index.priority,
        };
        let candidates = Candidates {
            index: &self.index,
            rules: &self.rules.rules,
            input,
            resolved: vec![OnceCell::new(); self.index.paths.len()],
        };
        self.rules.evaluate_ordered(
            input,
            strategy,
            schemas,
            (nodes, depth),
            order.iter().map(|&i| (i, &self.rules.rules[i])),
            |i, r, budget| candidates.matches(i, r, budget, depth),
        )
    }
}

pub(super) fn validate_predicates(rules: &RuleSet) -> Result<(), DecisionError> {
    fn literal(v: &OrchestrationValue) -> Result<(), DecisionError> {
        v.validate(Default::default())
            .map_err(|e| DecisionError::InvalidInput(e.to_string()))
    }
    let lookup = RuleLookup::new(&rules.rules);
    for rule in &rules.rules {
        let mut stack = vec![(&rule.predicate, 0)];
        let mut remaining = 4096;
        let mut ancestors = Vec::new();
        while let Some((predicate, depth)) = stack.pop() {
            expression::charge(depth, &mut remaining, 128)?;
            ancestors.truncate(depth);
            ancestors.push(predicate);
            match predicate {
                Predicate::All(parts) | Predicate::Any(parts) => {
                    if parts.len() > remaining.saturating_sub(stack.len()) {
                        return Err(DecisionError::PredicateBudgetExceeded);
                    }
                    stack.extend(parts.iter().map(|p| (p, depth + 1)))
                }
                Predicate::Not(p) => stack.push((p, depth + 1)),
                Predicate::RuleRef { rule_id } => {
                    let target = lookup.find(rule_id, &rules.rules).ok_or_else(|| {
                        DecisionError::InvalidInput("unresolved rule reference".into())
                    })?;
                    if ancestors.iter().any(|p| std::ptr::eq(*p, target)) {
                        return Err(DecisionError::InvalidInput("cyclic rule reference".into()));
                    }
                    stack.push((target, depth + 1));
                }
                Predicate::Numeric { left, right, .. } => {
                    left.validate(depth + 1, &mut remaining)?;
                    right.validate(depth + 1, &mut remaining)?;
                }
                Predicate::Date { left, right, .. } => {
                    for expr in [left, right] {
                        expression::charge(depth + 1, &mut remaining, 128)?;
                        expr.constant()?;
                    }
                }
                Predicate::DateWindow { value, start, end } => {
                    for _ in 0..3 {
                        expression::charge(depth + 1, &mut remaining, 128)?;
                    }
                    value.constant()?;
                    if let (Some(lo), Some(hi)) = (start.constant()?, end.constant()?) {
                        if lo >= hi {
                            return Err(DecisionError::InvalidInput(
                                "date window must have positive width".into(),
                            ));
                        }
                    }
                }
                Predicate::Equals { value, .. }
                | Predicate::Contains { value, .. }
                | Predicate::LessThan { value, .. }
                | Predicate::GreaterThan { value, .. } => literal(value)?,
                Predicate::In { values, .. } => {
                    for v in values {
                        literal(v)?
                    }
                }
                Predicate::Length {
                    min: Some(min),
                    max: Some(max),
                    ..
                } if min > max => {
                    return Err(DecisionError::InvalidInput(
                        "invalid predicate length bounds".into(),
                    ))
                }
                _ => {}
            }
        }
    }
    Ok(())
}

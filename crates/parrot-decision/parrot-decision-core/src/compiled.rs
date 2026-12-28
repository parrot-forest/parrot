//! Immutable execution order and lazy, per-path predicate indexes.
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
    numbers: Thresholds,
    strings: Thresholds,
    prefixes: BTreeMap<(usize, u8), usize>,
}

// Each guard gets a stable slot before the thresholds are ordered. Equal
// bounds, including mixed integer/float thresholds, share the same cuts.
#[derive(Default)]
struct Thresholds {
    sorted: Vec<(OrchestrationValue, usize)>,
    ranks: Vec<usize>,
}
impl Thresholds {
    fn add(&mut self, value: &OrchestrationValue) -> usize {
        let slot = self.sorted.len();
        self.sorted.push((value.clone(), slot));
        slot
    }
    fn finish(&mut self) {
        self.sorted.sort_unstable_by(|a, b| {
            compare_values(&a.0, &b.0).expect("homogeneous comparable thresholds")
        });
        self.ranks.resize(self.sorted.len(), 0);
        for (rank, (_, slot)) in self.sorted.iter().enumerate() {
            self.ranks[*slot] = rank;
        }
    }
    fn cuts(&self, actual: &OrchestrationValue) -> (usize, usize) {
        let lower = self
            .sorted
            .partition_point(|(v, _)| compare_values(v, actual).is_some_and(|c| c.is_lt()));
        let upper = self
            .sorted
            .partition_point(|(v, _)| compare_values(v, actual).is_some_and(|c| c.is_le()));
        (lower, upper)
    }
}

enum Test {
    Equals(usize),
    In(Vec<usize>),
    Range { slot: usize, text: bool, less: bool },
    Exists,
    Length(Option<u64>, Option<u64>),
    Prefix(usize),
}

impl PathIndex {
    fn bucket(&mut self, key: Key) -> usize {
        let next = self.buckets.len();
        *self.buckets.entry(key).or_insert(next)
    }
    fn build(&mut self, p: &Predicate) -> Option<Test> {
        Some(match p {
            Predicate::Equals { value, .. } => Test::Equals(self.bucket(Key::of(value)?)),
            Predicate::In { values, .. } => {
                let mut ids = values
                    .iter()
                    .map(|v| Some(self.bucket(Key::of(v)?)))
                    .collect::<Option<Vec<_>>>()?;
                ids.sort_unstable();
                ids.dedup();
                Test::In(ids)
            }
            Predicate::LessThan { value, .. } | Predicate::GreaterThan { value, .. } => {
                let text = matches!(value, OrchestrationValue::Text(_));
                let slot = if text {
                    self.strings.add(value)
                } else if value.numeric_cmp(value).is_some() {
                    self.numbers.add(value)
                } else {
                    return None;
                };
                Test::Range {
                    slot,
                    text,
                    less: matches!(p, Predicate::LessThan { .. }),
                }
            }
            Predicate::Exists { .. } => Test::Exists,
            Predicate::Length { min, max, .. } => Test::Length(*min, *max),
            Predicate::StartsWith { prefix, .. } => {
                let mut node = 0;
                for byte in prefix.bytes() {
                    let next = self.prefixes.len() + 1;
                    node = *self.prefixes.entry((node, byte)).or_insert(next);
                }
                Test::Prefix(node)
            }
            _ => return None,
        })
    }
}

#[derive(Default)]
struct Resolved<'a> {
    value: OnceCell<Option<&'a OrchestrationValue>>,
    bucket: OnceCell<Option<usize>>,
    cuts: OnceCell<(usize, usize)>,
    length: OnceCell<Option<u64>>,
    prefixes: OnceCell<Vec<usize>>,
}
impl<'a> Resolved<'a> {
    fn test(&self, path: &PathIndex, input: &'a OrchestrationValue, test: &Test) -> Option<bool> {
        let actual = *self.value.get_or_init(|| {
            let mut value = input;
            for segment in &path.segments {
                let OrchestrationValue::Map(map) = value else {
                    return None;
                };
                value = map.get(segment)?;
            }
            Some(value)
        });
        if matches!(test, Test::Exists) {
            return Some(actual.is_some());
        }
        let value = actual?;
        let bucket = || {
            *self
                .bucket
                .get_or_init(|| Key::of(value).and_then(|k| path.buckets.get(&k).copied()))
        };
        Some(match *test {
            Test::Exists => unreachable!(),
            Test::Equals(id) => bucket() == Some(id),
            Test::In(ref ids) => bucket().is_some_and(|id| ids.binary_search(&id).is_ok()),
            Test::Range { slot, text, less } => {
                let thresholds = if text && matches!(value, OrchestrationValue::Text(_)) {
                    &path.strings
                } else if !text && value.numeric_cmp(value).is_some() {
                    &path.numbers
                } else {
                    return None;
                };
                let (lo, hi) = *self.cuts.get_or_init(|| thresholds.cuts(value));
                if less {
                    thresholds.ranks[slot] >= hi
                } else {
                    thresholds.ranks[slot] < lo
                }
            }
            Test::Length(min, max) => {
                let len = (*self.length.get_or_init(|| match value {
                    OrchestrationValue::Text(s) => Some(s.chars().count() as u64),
                    OrchestrationValue::Bytes(b) => Some(b.len() as u64),
                    OrchestrationValue::List(v) => Some(v.len() as u64),
                    OrchestrationValue::Map(m) => Some(m.len() as u64),
                    _ => None,
                }))?;
                min.is_none_or(|m| len >= m) && max.is_none_or(|m| len <= m)
            }
            Test::Prefix(id) => {
                let OrchestrationValue::Text(s) = value else {
                    return None;
                };
                // Child ids always exceed parent ids, including the empty prefix.
                let visited = self.prefixes.get_or_init(|| {
                    let mut visited = vec![0];
                    let mut node = 0;
                    for byte in s.bytes() {
                        let Some(next) = path.prefixes.get(&(node, byte)) else {
                            break;
                        };
                        node = *next;
                        visited.push(node);
                    }
                    visited
                });
                visited.binary_search(&id).is_ok()
            }
        })
    }
}
struct Guard {
    path: usize,
    test: Test,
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
                let path = match first {
                    Predicate::Equals { path, .. }
                    | Predicate::In { path, .. }
                    | Predicate::LessThan { path, .. }
                    | Predicate::GreaterThan { path, .. }
                    | Predicate::Exists { path }
                    | Predicate::Length { path, .. }
                    | Predicate::StartsWith { path, .. } => path,
                    _ => return None,
                };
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
                let test = paths[id].build(first)?;
                Some(Guard {
                    path: id,
                    test,
                    conjunction,
                })
            })
            .collect();
        for path in &mut paths {
            path.numbers.finish();
            path.strings.finish();
        }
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
    resolved: Vec<Resolved<'a>>,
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
        expression::charge(0, remaining, depth)?;
        if guard.conjunction {
            expression::charge(1, remaining, depth)?;
        }
        let result =
            self.resolved[guard.path].test(&self.index.paths[guard.path], self.input, &guard.test);
        let hit = result == Some(true);
        if !guard.conjunction || result == Some(false) {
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
            resolved: (0..self.index.paths.len())
                .map(|_| Resolved::default())
                .collect(),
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

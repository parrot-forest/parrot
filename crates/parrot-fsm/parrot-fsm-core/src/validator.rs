use crate::definition::{BranchWeight, RemainderPolicy, StateMachineDefinition, Trigger};
use crate::error::ValidationReport;
use crate::guard::GuardExpr;
use crate::types::{Rational, RvKind, StateKey, VarId};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Performs full build-time static validation and returns
/// `(ValidationReport, machine_rv_topo_order, per_bucket_combined_rv_topo)`.
#[allow(clippy::type_complexity)]
pub(crate) fn validate_definition<S: StateKey>(
    def: &StateMachineDefinition<S>,
    max_expr_depth: usize,
    max_rvs_per_step: usize,
) -> (
    ValidationReport,
    Vec<VarId>,
    BTreeMap<(S, Trigger), Vec<VarId>>,
) {
    let mut report = ValidationReport::default();

    if def.machine_id.trim().is_empty() {
        report.push_error(
            "EMPTY_MACHINE_ID",
            "machine_id",
            "machine_id cannot be empty",
        );
    }

    if def.states.is_empty() {
        report.push_error("NO_STATES", "states", "at least one state must be declared");
    }

    // 1. State declarations & uniqueness
    let mut state_set = BTreeSet::new();
    let mut final_states = BTreeSet::new();
    for (idx, st) in def.states.iter().enumerate() {
        if !state_set.insert(st.state.clone()) {
            report.push_error(
                "DUPLICATE_STATE",
                format!("states[{}]", idx),
                format!("duplicate state {:?}", st.state),
            );
        }
        if st.final_state {
            final_states.insert(st.state.clone());
        }
        if let Some(ms) = st.timeout_ms {
            if ms == 0 {
                report.push_error(
                    "INVALID_TIMEOUT",
                    format!("states[{:?}].timeout_ms", st.state),
                    "timeout must be > 0 ms",
                );
            }
        }
    }

    if !state_set.contains(&def.initial_state) {
        report.push_error(
            "MISSING_INITIAL_STATE",
            "initial_state",
            format!(
                "initial_state {:?} is not declared in states",
                def.initial_state
            ),
        );
    }

    // 2. Random variable declarations, distribution validation & DAG acyclicity (Kahn's algorithm)
    let mut rv_kinds: BTreeMap<VarId, RvKind> = BTreeMap::new();
    let mut rv_deps: BTreeMap<VarId, Vec<VarId>> = BTreeMap::new();

    for (idx, rv) in def.random_vars.iter().enumerate() {
        if rv.id.trim().is_empty() {
            report.push_error(
                "EMPTY_RV_ID",
                format!("random_vars[{}]", idx),
                "random variable id cannot be empty",
            );
            continue;
        }
        if rv_kinds.contains_key(&rv.id) {
            report.push_error(
                "DUPLICATE_RV_ID",
                format!("random_vars.{}", rv.id),
                format!("duplicate random variable '{}'", rv.id),
            );
            continue;
        }
        if let Err(msg) = rv.distribution.validate() {
            report.push_error(
                "INVALID_DISTRIBUTION",
                format!("random_vars.{}", rv.id),
                msg,
            );
        }
        rv_kinds.insert(rv.id.clone(), rv.distribution.value_kind());
        let mut deps = Vec::new();
        rv.distribution.collect_dependencies(&mut deps);
        rv_deps.insert(rv.id.clone(), deps);
    }

    // Check missing RV dependencies and build DAG
    let mut in_degree: BTreeMap<VarId, usize> = BTreeMap::new();
    let mut adj: BTreeMap<VarId, Vec<VarId>> = BTreeMap::new();
    for id in rv_kinds.keys() {
        in_degree.insert(id.clone(), 0);
        adj.insert(id.clone(), Vec::new());
    }

    for (id, deps) in &rv_deps {
        let mut unique_deps = BTreeSet::new();
        for dep in deps {
            if !rv_kinds.contains_key(dep) {
                report.push_error(
                    "UNDECLARED_RV_DEP",
                    format!("random_vars.{}", id),
                    format!(
                        "random variable '{}' depends on undeclared RV '{}'",
                        id, dep
                    ),
                );
            } else if unique_deps.insert(dep.clone()) {
                adj.entry(dep.clone()).or_default().push(id.clone());
                *in_degree.entry(id.clone()).or_insert(0) += 1;
            }
        }
    }

    let mut queue: VecDeque<VarId> = in_degree
        .iter()
        .filter_map(|(k, &deg)| if deg == 0 { Some(k.clone()) } else { None })
        .collect();
    let mut rv_topo_order = Vec::with_capacity(rv_kinds.len());

    while let Some(u) = queue.pop_front() {
        rv_topo_order.push(u.clone());
        if let Some(children) = adj.get(&u) {
            for v in children {
                if let Some(deg) = in_degree.get_mut(v) {
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(v.clone());
                    }
                }
            }
        }
    }

    if rv_topo_order.len() < rv_kinds.len() {
        let cyclic: Vec<String> = in_degree
            .into_iter()
            .filter_map(|(k, d)| if d > 0 { Some(k) } else { None })
            .collect();
        report.push_error(
            "RV_DEPENDENCY_CYCLE",
            "random_vars",
            format!(
                "cyclic random variable dependency detected involving: {}",
                cyclic.join(", ")
            ),
        );
    }

    // 2b. Collect and validate Group-Scoped RVs per `(from, trigger)` bucket (Fail-Fast on shadowing)
    let mut bucket_local_kinds: BTreeMap<(S, Trigger), BTreeMap<VarId, RvKind>> = BTreeMap::new();
    let mut bucket_local_deps: BTreeMap<(S, Trigger), BTreeMap<VarId, Vec<VarId>>> =
        BTreeMap::new();
    let mut register_local_rvs =
        |from: &S,
         trigger: &Trigger,
         owner_path: &str,
         locals: &[crate::definition::RandomVarSpec]| {
            let key = (from.clone(), trigger.clone());
            let kinds_map = bucket_local_kinds.entry(key.clone()).or_default();
            let deps_map = bucket_local_deps.entry(key).or_default();
            for rv in locals {
                let rv_path = format!("{}.local_random_vars.{}", owner_path, rv.id);
                if rv.id.trim().is_empty() {
                    report.push_error(
                        "EMPTY_RV_ID",
                        &rv_path,
                        "local random variable id cannot be empty",
                    );
                    continue;
                }
                if rv_kinds.contains_key(&rv.id) {
                    report.push_error(
                        "SHADOWED_RV_ID",
                        &rv_path,
                        format!(
                            "group-scoped random variable '{}' shadows machine-level random variable",
                            rv.id
                        ),
                    );
                    continue;
                }
                if kinds_map.contains_key(&rv.id) {
                    report.push_error(
                        "DUPLICATE_LOCAL_RV_ID",
                        &rv_path,
                        format!(
                            "duplicate group-scoped random variable '{}' in same (from, trigger) bucket",
                            rv.id
                        ),
                    );
                    continue;
                }
                if let Err(msg) = rv.distribution.validate() {
                    report.push_error("INVALID_DISTRIBUTION", &rv_path, msg);
                }
                kinds_map.insert(rv.id.clone(), rv.distribution.value_kind());
                let mut deps = Vec::new();
                rv.distribution.collect_dependencies(&mut deps);
                deps_map.insert(rv.id.clone(), deps);
            }
        };

    for t in &def.transitions {
        if !t.local_random_vars.is_empty() {
            register_local_rvs(
                &t.from,
                &t.trigger,
                &format!("transitions.{}", t.id),
                &t.local_random_vars,
            );
        }
    }
    for g in &def.stochastic_groups {
        if !g.local_random_vars.is_empty() {
            register_local_rvs(
                &g.from,
                &g.trigger,
                &format!("stochastic_groups.{}", g.id),
                &g.local_random_vars,
            );
        }
    }

    // Build per-bucket combined topological orders & detect cycles in local RVs
    let mut bucket_rv_topo: BTreeMap<(S, Trigger), Vec<VarId>> = BTreeMap::new();
    for (bucket_key, local_kinds) in &bucket_local_kinds {
        let mut combined_kinds = rv_kinds.clone();
        combined_kinds.extend(local_kinds.iter().map(|(k, v)| (k.clone(), *v)));
        let mut combined_deps = rv_deps.clone();
        if let Some(ld) = bucket_local_deps.get(bucket_key) {
            combined_deps.extend(ld.iter().map(|(k, v)| (k.clone(), v.clone())));
        }

        let mut b_indeg: BTreeMap<VarId, usize> =
            combined_kinds.keys().map(|k| (k.clone(), 0)).collect();
        let mut b_adj: BTreeMap<VarId, Vec<VarId>> = combined_kinds
            .keys()
            .map(|k| (k.clone(), Vec::new()))
            .collect();
        for (id, deps) in &combined_deps {
            let mut uniq = BTreeSet::new();
            for dep in deps {
                if !combined_kinds.contains_key(dep) {
                    if local_kinds.contains_key(id) {
                        report.push_error(
                            "UNDECLARED_RV_DEP",
                            format!(
                                "bucket({:?}, {:?}).local_rv.{}",
                                bucket_key.0, bucket_key.1, id
                            ),
                            format!("local RV '{}' depends on undeclared RV '{}'", id, dep),
                        );
                    }
                } else if uniq.insert(dep.clone()) {
                    b_adj.entry(dep.clone()).or_default().push(id.clone());
                    *b_indeg.entry(id.clone()).or_insert(0) += 1;
                }
            }
        }
        let mut bq: VecDeque<VarId> = b_indeg
            .iter()
            .filter_map(|(k, &d)| if d == 0 { Some(k.clone()) } else { None })
            .collect();
        let mut topo = Vec::with_capacity(combined_kinds.len());
        while let Some(u) = bq.pop_front() {
            topo.push(u.clone());
            if let Some(children) = b_adj.get(&u) {
                for v in children {
                    if let Some(d) = b_indeg.get_mut(v) {
                        *d -= 1;
                        if *d == 0 {
                            bq.push_back(v.clone());
                        }
                    }
                }
            }
        }
        if topo.len() < combined_kinds.len() {
            report.push_error(
                "RV_DEPENDENCY_CYCLE",
                format!("bucket({:?}, {:?})", bucket_key.0, bucket_key.1),
                "cyclic dependency detected among group-scoped random variables",
            );
        }
        bucket_rv_topo.insert(bucket_key.clone(), topo);
    }

    // 3. Validate transitions & stochastic groups
    let mut rule_ids = BTreeSet::new();
    let mut bucket_rules: BTreeMap<(S, Trigger), Vec<(i32, bool, String)>> = BTreeMap::new();
    let mut bucket_rvs: BTreeMap<(S, Trigger), BTreeSet<VarId>> = BTreeMap::new();
    let mut reach_adj: BTreeMap<S, Vec<S>> = BTreeMap::new();
    let mut auto_unconditional_adj: BTreeMap<S, Vec<S>> = BTreeMap::new();

    for t in &def.transitions {
        let path = format!("transitions.{}", t.id);
        if t.id.trim().is_empty() {
            report.push_error(
                "EMPTY_TRANSITION_ID",
                &path,
                "transition id cannot be empty",
            );
        } else if !rule_ids.insert(t.id.clone()) {
            report.push_error(
                "DUPLICATE_TRANSITION_ID",
                &path,
                format!("duplicate transition/group id '{}'", t.id),
            );
        }
        if !state_set.contains(&t.from) {
            report.push_error(
                "UNKNOWN_SOURCE_STATE",
                &path,
                format!("source state {:?} is not declared", t.from),
            );
        }
        if !state_set.contains(&t.to) {
            report.push_error(
                "UNKNOWN_TARGET_STATE",
                &path,
                format!("target state {:?} is not declared", t.to),
            );
        }
        if final_states.contains(&t.from) {
            report.push_warning(
                "OUTGOING_FROM_FINAL",
                &path,
                format!("transition '{}' leaves final state {:?}", t.id, t.from),
            );
        }
        if let Trigger::Event(ev) = &t.trigger {
            if ev.trim().is_empty() {
                report.push_error("EMPTY_EVENT", &path, "event name cannot be empty");
            }
        }
        let mut eff_kinds = rv_kinds.clone();
        if let Some(lk) = bucket_local_kinds.get(&(t.from.clone(), t.trigger.clone())) {
            eff_kinds.extend(lk.iter().map(|(k, v)| (k.clone(), *v)));
        }
        validate_guard(&t.guard, &eff_kinds, max_expr_depth, &path, &mut report);

        let mut vars = BTreeSet::new();
        t.guard.collect_vars(&mut vars);
        bucket_rvs
            .entry((t.from.clone(), t.trigger.clone()))
            .or_default()
            .extend(vars);
        bucket_rules
            .entry((t.from.clone(), t.trigger.clone()))
            .or_default()
            .push((t.priority, t.guard.is_always(), t.id.clone()));

        reach_adj
            .entry(t.from.clone())
            .or_default()
            .push(t.to.clone());
        if t.trigger == Trigger::Auto && t.guard.is_always() {
            auto_unconditional_adj
                .entry(t.from.clone())
                .or_default()
                .push(t.to.clone());
        }
    }

    for g in &def.stochastic_groups {
        let path = format!("stochastic_groups.{}", g.id);
        if g.id.trim().is_empty() {
            report.push_error(
                "EMPTY_GROUP_ID",
                &path,
                "stochastic group id cannot be empty",
            );
        } else if !rule_ids.insert(g.id.clone()) {
            report.push_error(
                "DUPLICATE_TRANSITION_ID",
                &path,
                format!("duplicate transition/group id '{}'", g.id),
            );
        }
        if !state_set.contains(&g.from) {
            report.push_error(
                "UNKNOWN_SOURCE_STATE",
                &path,
                format!("source state {:?} is not declared", g.from),
            );
        }
        if let Trigger::Event(ev) = &g.trigger {
            if ev.trim().is_empty() {
                report.push_error("EMPTY_EVENT", &path, "event name cannot be empty");
            }
        }
        if let RemainderPolicy::Fallback(fb) = &g.remainder {
            if !state_set.contains(fb) {
                report.push_error(
                    "UNKNOWN_FALLBACK_STATE",
                    &path,
                    format!("fallback state {:?} is not declared", fb),
                );
            } else {
                reach_adj
                    .entry(g.from.clone())
                    .or_default()
                    .push(fb.clone());
            }
        }
        if g.branches.is_empty() {
            report.push_error(
                "EMPTY_STOCHASTIC_BRANCHES",
                &path,
                "stochastic group requires at least one branch",
            );
        }
        let mut eff_kinds = rv_kinds.clone();
        if let Some(lk) = bucket_local_kinds.get(&(g.from.clone(), g.trigger.clone())) {
            eff_kinds.extend(lk.iter().map(|(k, v)| (k.clone(), *v)));
        }
        validate_guard(&g.guard, &eff_kinds, max_expr_depth, &path, &mut report);

        let mut vars = BTreeSet::new();
        g.guard.collect_vars(&mut vars);

        let mut branch_ids = BTreeSet::new();
        let mut all_explicit_prob = true;
        let mut all_rational_prob = true;
        let mut prob_sum_f64 = 0.0f64;
        let mut prob_sum_rat = Some(Rational::ZERO);
        let mut weight_sum_f64 = 0.0f64;
        let mut any_dynamic_weight = false;

        for b in &g.branches {
            let bpath = format!("{}.branches.{}", path, b.id);
            if b.id.trim().is_empty() {
                report.push_error("EMPTY_BRANCH_ID", &bpath, "branch id cannot be empty");
            } else if !branch_ids.insert(b.id.clone()) {
                report.push_error(
                    "DUPLICATE_BRANCH_ID",
                    &bpath,
                    format!("duplicate branch id '{}'", b.id),
                );
            }
            if !state_set.contains(&b.to) {
                report.push_error(
                    "UNKNOWN_TARGET_STATE",
                    &bpath,
                    format!("target state {:?} is not declared", b.to),
                );
            } else {
                reach_adj
                    .entry(g.from.clone())
                    .or_default()
                    .push(b.to.clone());
            }
            validate_guard(&b.guard, &eff_kinds, max_expr_depth, &bpath, &mut report);
            b.guard.collect_vars(&mut vars);

            match &b.weight {
                BranchWeight::Prob(p) => {
                    if let Err(msg) = p.validate() {
                        report.push_error("INVALID_PROBABILITY", &bpath, msg);
                    } else {
                        prob_sum_f64 += p.to_f64();
                        weight_sum_f64 += p.to_f64();
                        if let Some(r) = p.as_rational() {
                            prob_sum_rat = prob_sum_rat.and_then(|acc| acc.checked_add(r));
                        } else {
                            all_rational_prob = false;
                        }
                    }
                }
                BranchWeight::Weight(w) => {
                    all_explicit_prob = false;
                    all_rational_prob = false;
                    if let Err(msg) = w.validate() {
                        report.push_error("INVALID_WEIGHT", &bpath, msg);
                    } else {
                        weight_sum_f64 += w.to_f64();
                    }
                }
                BranchWeight::Dynamic { evaluator } => {
                    all_explicit_prob = false;
                    all_rational_prob = false;
                    any_dynamic_weight = true;
                    if evaluator.trim().is_empty() {
                        report.push_error(
                            "EMPTY_DYNAMIC_EVALUATOR",
                            &bpath,
                            "dynamic branch evaluator cannot be empty",
                        );
                    }
                }
            }
        }

        if !any_dynamic_weight && !g.branches.is_empty() && weight_sum_f64 <= 0.0 {
            report.push_error(
                "ZERO_TOTAL_WEIGHT",
                &path,
                "sum of branch probabilities/weights must be > 0",
            );
        }

        // Static probability conservation check when using explicit probabilities with non-renormalizing policy
        let all_unconditional_branches = g.branches.iter().all(|b| b.guard.is_always());
        if all_explicit_prob && !g.branches.is_empty() {
            let exceeds_one = if all_rational_prob {
                prob_sum_rat
                    .map(|r| r > Rational::ONE)
                    .unwrap_or(prob_sum_f64 > 1.0 + 1e-9)
            } else {
                prob_sum_f64 > 1.0 + 1e-9
            };
            let below_one = if all_rational_prob {
                prob_sum_rat
                    .map(|r| r < Rational::ONE)
                    .unwrap_or(prob_sum_f64 < 1.0 - 1e-9)
            } else {
                prob_sum_f64 < 1.0 - 1e-9
            };

            match &g.remainder {
                RemainderPolicy::Stay | RemainderPolicy::Fallback(_) if exceeds_one => {
                    report.push_error(
                        "PROBABILITY_SUM_EXCEEDS_ONE",
                        &path,
                        format!(
                            "explicit branch probabilities sum to {:.6} > 1.0 under {:?}",
                            prob_sum_f64, g.remainder
                        ),
                    );
                }
                RemainderPolicy::Fail if exceeds_one => {
                    report.push_error(
                        "PROBABILITY_SUM_EXCEEDS_ONE",
                        &path,
                        format!(
                            "explicit branch probabilities sum to {:.6} > 1.0 under RemainderPolicy::Fail",
                            prob_sum_f64
                        ),
                    );
                }
                RemainderPolicy::Fail if all_unconditional_branches && below_one => {
                    report.push_error(
                        "PROBABILITY_NOT_CONSERVED",
                        &path,
                        format!(
                            "unconditional branch probabilities sum to {:.6} < 1.0 under RemainderPolicy::Fail",
                            prob_sum_f64
                        ),
                    );
                }
                _ => {}
            }
        }

        bucket_rvs
            .entry((g.from.clone(), g.trigger.clone()))
            .or_default()
            .extend(vars);
        bucket_rules
            .entry((g.from.clone(), g.trigger.clone()))
            .or_default()
            .push((g.priority, false, g.id.clone()));
    }

    // 4. Budget check: RVs per step & shadowing diagnostics
    for ((from, trigger), vars) in &bucket_rvs {
        // Expand transitive RV dependencies
        let mut expanded = vars.clone();
        let mut stack: Vec<VarId> = vars.iter().cloned().collect();
        while let Some(v) = stack.pop() {
            if let Some(deps) = rv_deps.get(&v) {
                for d in deps {
                    if expanded.insert(d.clone()) {
                        stack.push(d.clone());
                    }
                }
            }
            if let Some(deps) = bucket_local_deps
                .get(&(from.clone(), trigger.clone()))
                .and_then(|m| m.get(&v))
            {
                for d in deps {
                    if expanded.insert(d.clone()) {
                        stack.push(d.clone());
                    }
                }
            }
        }
        if expanded.len() > max_rvs_per_step {
            report.push_error(
                "MAX_RVS_PER_STEP_EXCEEDED",
                format!("bucket({:?}, {:?})", from, trigger),
                format!(
                    "step references {} RVs (including dependencies), exceeding limit {}",
                    expanded.len(),
                    max_rvs_per_step
                ),
            );
        }
    }

    for ((from, trigger), mut rules) in bucket_rules {
        rules.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut seen_unconditional: Option<String> = None;
        for (_prio, is_always, id) in rules {
            if let Some(shadowed_by) = &seen_unconditional {
                report.push_warning(
                    "SHADOWED_RULE",
                    format!("bucket({:?}, {:?}).{}", from, trigger, id),
                    format!(
                        "rule '{}' is shadowed by unconditional higher/equal-priority rule '{}'",
                        id, shadowed_by
                    ),
                );
            } else if is_always {
                seen_unconditional = Some(id);
            }
        }
    }

    // 5. Reachability warning from initial_state
    if state_set.contains(&def.initial_state) {
        let mut visited = BTreeSet::new();
        let mut q = VecDeque::new();
        visited.insert(def.initial_state.clone());
        q.push_back(def.initial_state.clone());
        while let Some(cur) = q.pop_front() {
            if let Some(nexts) = reach_adj.get(&cur) {
                for n in nexts {
                    if visited.insert(n.clone()) {
                        q.push_back(n.clone());
                    }
                }
            }
        }
        for st in &state_set {
            if !visited.contains(st) {
                report.push_warning(
                    "UNREACHABLE_STATE",
                    format!("states.{:?}", st),
                    format!(
                        "state {:?} is unreachable from initial state {:?}",
                        st, def.initial_state
                    ),
                );
            }
        }
    }

    // 6. Unconditional deterministic AUTO cycle detection
    if has_cycle(&auto_unconditional_adj) {
        report.push_error(
            "AUTO_CYCLE",
            "transitions",
            "unconditional deterministic AUTO transition cycle detected",
        );
    }

    (report, rv_topo_order, bucket_rv_topo)
}

fn validate_guard(
    guard: &GuardExpr,
    rv_kinds: &BTreeMap<VarId, RvKind>,
    max_expr_depth: usize,
    path: &str,
    report: &mut ValidationReport,
) {
    let depth = guard.depth();
    if depth > max_expr_depth {
        report.push_error(
            "GUARD_DEPTH_EXCEEDED",
            path,
            format!(
                "guard expression depth {} exceeds limit {}",
                depth, max_expr_depth
            ),
        );
    }
    if let Err(msg) = guard.validate(rv_kinds) {
        report.push_error("INVALID_GUARD", path, msg);
    }
}

fn has_cycle<S: Ord + Clone>(adj: &BTreeMap<S, Vec<S>>) -> bool {
    let mut state: BTreeMap<S, u8> = BTreeMap::new(); // 0=unvisited, 1=visiting, 2=done
    fn dfs<S: Ord + Clone>(
        node: &S,
        adj: &BTreeMap<S, Vec<S>>,
        state: &mut BTreeMap<S, u8>,
    ) -> bool {
        state.insert(node.clone(), 1);
        if let Some(nexts) = adj.get(node) {
            for n in nexts {
                match state.get(n).copied().unwrap_or(0) {
                    1 => return true,
                    0 if dfs(n, adj, state) => return true,
                    _ => {}
                }
            }
        }
        state.insert(node.clone(), 2);
        false
    }
    for k in adj.keys() {
        if state.get(k).copied().unwrap_or(0) == 0 && dfs(k, adj, &mut state) {
            return true;
        }
    }
    false
}

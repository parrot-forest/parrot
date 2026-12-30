# Decision 规则与回放

**锁版可用** 的范围是进程内确定性判断。给输入固定 Schema、策略版本、缺失值处理和冲突策略。用 `RuleSet` 表达规则集合，用 `DecisionTable` 与 `DecisionTableRow` 组织表格。规则由 `Predicate` 和结果构成。

## 先确定冲突策略

```rust
use parrot_decision_core::ConflictStrategy;
let strategy = ConflictStrategy::FirstMatch;
let result = rules.evaluate_with_budget(&input, strategy, 512, 24)?;
```

`rules` 是已校验的 RuleSet。最后两个入参分别限制谓词节点总数和深度，示例值需按规则规模调整。含外部 Schema 时走 `evaluate_registered`。频繁评估可用 `CompiledRuleSet::compile`。

| 选择 | 行为与测试 |
|---|---|
| FirstMatch | 按声明顺序。故意把后一条优先级调高，仍应命中第一条满足条件的规则 |
| HighestPriority、MostSpecific | 比较优先级或特异性，补充相等边界测试 |
| ErrorOnTie、Collect | 前者需要处理并列错误，后者需要为收集结果定义输出 Schema |
| DenyOverrides、PermitOverrides | 事先明确许可与拒绝结果的表达，测试冲突与无匹配 |

## 解释与再现

保存规则版本、输入摘要、事实快照和解释。`record(&input, strategy)` 生成 DecisionRecord，使用相同规则和 `replay(&record, strategy)` 校验历史结果。正式切换前用 `diff`、`canonical_digest` 或含注册表的对应接口检查变化。缺失事实用 UnknownOutcome 保留原因，不能悄悄当作否定答案。

**实验 / 慎用** 涵盖外部事实、评分校准、概率采样、时序、灰度、实验分流和审计后端。影子评估只读。缓存键包含租户、策略和事实版本。概率回放还须保存分布与采样。要根据上一次状态决定下一步时交给 [FSM](fsm.md)。

[决策组件清单](../../docs/PARROT_DECISION_ENGINE.md) · [规则实现](../../crates/parrot-decision/parrot-decision-core/src/lib.rs) · [运行适配](../../crates/parrot-decision/parrot-decision-runtime/src/lib.rs)

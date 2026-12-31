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

[规则实现](../../crates/parrot-decision/parrot-decision-core/src/lib.rs) · [运行适配](../../crates/parrot-decision/parrot-decision-runtime/src/lib.rs) · [编排专题](../orchestration/06-decision-rules.md)

## RuleSet 的生命周期

策略先编译和校验，再注册不可变版本。运行接纳时固定 policy_id、policy_version、输入 Schema、事实版本和实验选择。后续求值不能偷偷读取最新策略。

## FirstMatch 与优先级

FirstMatch 按声明顺序。HighestPriority 按优先级。ErrorOnTie 在无法区分时停止。把策略选择写入审计，避免维护者看到结果却不知道规则如何排序。

## 事实和时间

FactRequest 绑定租户、主体、事实名称、截止时间和请求身份。事实响应带来源、版本、观察时间、摘要和 TTL。TemporalRule 使用逻辑时间，重启和回放不能依赖当前墙钟。

## 解释和回放

DecisionExplanation 给用户看，DecisionAuditRecord 给审计查。回放使用原策略、输入摘要、事实快照、逻辑时间和随机源。回放不重新调用有副作用的事实服务。

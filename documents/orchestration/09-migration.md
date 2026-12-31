# API 稳定性与应用迁移：升级前先知道哪里会动

升级编排平台时，真正危险的不是 Cargo 报错，而是旧流程还能运行，却在新版本里被解释成了另一件事。这篇教你把接口、存储、协议和运行中的实例分开处理，避免一次升级同时改变四个变量。

## 先划出四个稳定层级

### 稳定入口

Core 的值、Schema、图定义、NodeOutcome、NodeContext，Runtime 的 NodeExecutor、RunRequest、RunResult、RunStatus，以及 Provider API 的 ModelRequest、ModelResponse、ProviderError，适合作为业务代码的直接依赖。使用时仍然要锁版本、跑消费者测试、检查枚举新增分支。

### 锁版可用

Durable trait、Actor adapter、Workflow runtime、Decision runtime、FSM adapter 和 Scheme wire 已经有清晰合同，但具体后端或适配器可能随特性和部署方式变化。把它们包在自己的装配层里，业务节点不要到处 new PostgreSQL、Actor connection 或 VM。

### 实验和慎用

远程 Worker、具体数据库实现、概率后端、原生 Scheme runtime、跨主机接管和归档策略需要目标环境验证。它们适合平台团队维护，应用团队通过受控门面使用。

### 不要新用

兼容模块、旧 Datum、InlineSchemeHost、内部存储布局、测试辅助类型和直接操作邮箱的代码不要用于新集成。旧应用可以先兼容读，不能继续扩大使用面。

## 先做 API 盘点

在升级分支里运行：

```sh
cargo tree --workspace
cargo check -p your-application --locked
rg 'parrot_(orchestration|workflow|decision|agent|fsm)' src tests
```

把结果分成五类：公开类型、结构体字面量、枚举匹配、trait 实现和持久化格式。最容易漏的是结构体字面量。Core 给 NodeSpec 或 RunRequest 增加字段后，业务代码会在编译时发现，但使用 serde 的配置文件可能直到运行才失败。

## 先升级纯内存消费者

创建一个最小消费者工程，只依赖 Core 和 Runtime，复制一张最小流程。升级后先验证：

- 图可以构建。
- Schema 可以注册和校验。
- MemoryNode 可以执行。
- NodeOutcome 的每个分支都有处理。
- RunResult 可以正常读取。
- 取消和 deadline 的错误没有被吞掉。

这个工程不应该连接数据库、Actor、模型或 Scheme。它用来判断基础契约是否破坏。基础消费者通过以后，再升级后端和应用适配器。

## 再升级持久化

持久化升级分两步。先让新程序只读旧检查点，确认它能识别 namespace、flow_version、revision、事件游标、outbox 和未知操作。再在维护窗口启用新写入。

如果新格式增加字段，旧程序不能覆盖新字段。必要时保留双写或只读兼容层。对正在 Waiting、Unknown、HumanTask、Subflow 和 Compensation 的运行做单独清单，不要用“流程数量”代替逐类检查。

## 升级枚举和错误

Runtime 的 RunStatus、NodeOutcome、Actor delivery status、ProviderEvent、FsmOperation 和 SchemeMessageKind 都可能增加分支。Rust 的穷举匹配会提醒你，动态语言或字符串映射不会。

升级时为未知分支定义默认行为：

- Unknown 保持未决并等待查证。
- Waiting 保持等待，不自动重新派发。
- Cancelled 不再启动新业务动作。
- 新增事件类型默认记录并拒绝执行，直到适配器支持。

不要把所有未知值转换成 Failed。那会把“未来版本暂时看不懂”伪装成业务失败。

## 存量运行的迁移

每个运行有自己的 flow_version、node version、policy version、machine definition version 和 provider binding。新部署可以接收新运行，但旧运行要继续使用原版本，除非你有可执行的迁移计划。

迁移计划至少包含：

1. 当前状态如何映射到新状态。
2. 每个等待点如何迁移。
3. 活动操作是否仍能用原 operation_id 查到。
4. 补偿栈是否保持顺序。
5. 旧事件如何被新消费者读取。
6. 回滚时旧程序能否读取新生成的记录。

迁移正在等待审批的运行时，不要只改图版本。先迁移任务记录、提交接口和后继边，再允许新 Worker 领取。

## Scheme 的迁移

Scheme v2 的 canonical Datum 和旧 JSON 表示不是同一种值。升级时保留旧格式的只读解码，写入统一使用 v2。对于精确数、符号、字节和宿主引用，必须明确投影或拒绝策略。

PendingToken 绑定 VM 代次、流程版本、节点和能力代次。旧 token 不能因为可以被解析就交给新 VM。提供显式 continuation migration，或者让旧运行保持在旧宿主中直到结束。

## Provider 和 MCP 的迁移

Provider 的能力位和错误分类是应用合同的一部分。升级供应商时固定一份真实请求和一份流式请求，比较：

- 请求消息顺序。
- 工具 Schema。
- 多媒体处理。
- finish_reason。
- token 和字节计量。
- OutcomeUnknown 的条件。

MCP 工具版本要进入工具清单。旧会话恢复时继续用旧工具版本，不能因为服务端默认指向最新版就改变历史行为。

## 发布和回滚

发布顺序建议是：

1. 发布能读旧数据的新版本。
2. 更新 Worker 和适配器。
3. 发布新流程版本。
4. 只把新流量路由到新版本。
5. 观察 Waiting、Unknown、Conflict、Fenced 和预算拒绝。
6. 再扩大灰度。

回滚前先停止新版本领取，等待已经接收的操作完成或进入可查证状态。数据库不能直接降级 schema 后期待旧程序继续工作。先验证旧程序能读当前记录，再决定是否回滚。

## 迁移验收表

|对象|正常升级|中断升级|回滚检查|
|---|---|---|---|
|纯内存图|重新编译并执行|构建中断不产生运行|旧消费者仍可编译|
|检查点|读旧、写新|提交回复丢失可查证|旧程序不覆盖新字段|
|Timer|旧 timer 可领取|领取后进程退出可接管|旧调度器不重复确认|
|Actor|旧版本消息可完成|回复丢失进入 Unknown|旧 Worker 不领新版本|
|Provider|文字、流、多媒体|首块后断线可对账|旧请求仍按旧模型绑定|
|Scheme|v2 帧往返|PendingToken 可恢复|旧 token 不误交给新 VM|


+
## 兼容层的退出计划

兼容层不是永久的第二套 API。先限制新代码不能引用旧入口，再给存量应用提供迁移告警。兼容读可以保留一段时间，兼容写要尽快收敛到新格式。最后删除前，搜索工作区、独立消费者和部署脚本的引用。

迁移完成的判断不是“新版本能启动”，而是旧运行、旧事件、旧 token、旧 outbox 和旧 Actor receipt 都能被新程序正确处理。

## 结构体和 serde 配置迁移

结构体增加字段时，使用默认值的字段要明确业务含义。对外配置可以使用版本字段，让旧配置走旧解析器，新配置走新解析器。不要让同一个 JSON 在不同版本中静默改变含义。

枚举新增分支时，持久化值最好带版本或使用稳定字符串。未知分支在读取时保留原始值或转为明确的 Unsupported，而不是丢失记录。

## 共享 Runtime 的迁移

共享 Parrot Actor Runtime 的应用升级时，不要同时替换所有 Actor binding。先注册新 binding，再把新流程路由到新 binding。旧运行保存旧 binding，等没有活动步骤后再退休。

专用 Runtime 的迁移可以逐个实例做。切换前停止旧实例领取，确认没有未对账操作，再启动新实例。仍有 Unknown 的实例需要保留旧查询入口。

## Provider 和模型版本

模型版本变化可能改变结构化输出、工具调用和费用。把 provider_id、model、请求模板版本和能力快照写进 Session turn。恢复旧 turn 时使用原绑定，新的 turn 才使用新模型。

如果业务允许重新生成，创建新 turn 或新的 replay run，不修改原完成轮次。用户界面应区分“原回答”和“重新生成”。

## 存储迁移的演练

在副本环境复制真实数据的结构和少量脱敏记录。执行旧版本写入、旧版本未决、新版本读取、新版本写入、旧版本读取和回滚。重点观察：

- CAS revision 是否连续。
- fencing token 是否递增。
- Timer claim 是否能被接管。
- Event cursor 是否从正确位置继续。
- Outbox 是否重复。
- Unknown 是否仍可查证。

## 回滚决策

如果新版本只改变计算，不改变存储格式，可以直接停止新 Worker 并切回旧 Worker。若新版本已经写入不可读的新格式，必须先完成反向迁移或保持新 Worker 作为恢复器。

业务动作已经派发后，回滚不能让旧程序重新发送。先清点 operation_id 和回执，再决定路由。

+
## 迁移的实际脚本

迁移工具先扫描运行，不写入。输出运行身份、版本、等待类型、外部操作和是否具备迁移函数。人工确认后才执行具体批次。每个批次有自己的 command_id 和 expected_revision。

迁移后再次扫描，比较旧状态和新状态映射。发现一个未知节点、未知事件或无法映射的补偿记录就停止该运行，不影响其他运行。批次失败时按已完成的迁移记录继续，而不是重新迁移整批。

## 数据库 schema 的变更

先增加可选列和索引，再发布能读新列的程序，最后切换写入。删除旧列前确认旧程序和回滚程序都不会写。索引和约束变更要考虑运行中的长事务。

存储迁移不能改变 operation_id、event_id、timer_id、task_id 和 run_id 的语义。可以改变内部物理布局，但要保持相同的查询和冲突行为。

## 变更后的消费者测试

真实消费者工程固定一个旧锁文件和一个新锁文件。旧消费者读取旧数据，新消费者读取旧数据，旧消费者读取新数据，最后新消费者写入并恢复。每次都检查错误分类和是否出现静默降级。

把这个消费者放进发布流水线。单元测试无法发现重导出路径、feature 组合和发布包遗漏。

+
## 迁移阶段的运行规则

准备阶段只读并生成清单。双读阶段新程序能读旧数据，但继续由旧程序写。双写阶段新程序写新字段，同时保留旧程序所需字段。切换阶段停止旧写者，让新程序独占。退休阶段删除旧读写路径。

每个阶段都有回滚动作。准备阶段撤销发布即可，双读阶段停止新程序即可，双写阶段需要保证两份写入一致，切换阶段要保护已经派发的 operation，退休阶段不能再轻易回滚。

### 分片迁移 journal 的 CAS

分片布局迁移的 journal 不能只做最后写入者获胜。`ShardMigrationPlan::plan_revision` 是与布局
revision 分离的单调序号，阶段、键游标或终态变化都会推进它。控制器提交下一阶段时携带完整的
旧计划，`ShardMigrationStore::compare_and_save` 只有在持久 journal 仍与旧计划完全一致时才写入。
旧控制器会收到明确的 stale 错误，不能继续覆盖新控制器的阶段。

`FileShardMigrationStore` 使用每个族独立的 `create_new` 文件 lease，跨同一主机的进程先按
owner PID/token 竞争 lease，再在 lease 内完成比较和写入。已退出进程的过期 lease 通过原子
rename 回收，Unix 使用无信号 PID 探测，Windows 使用 `OpenProcess`/`WaitForSingleObject`，真实双进程测试覆盖等待、释放和写入顺序。它仍是单机参考后端，不能代替跨主机
生产后端。生产后端需要把比较和写入放进同一个数据库或控制服务事务，并绑定 owner、lease
和 fencing token。
路由切换与 journal 提交之间仍可能出现进程中断，恢复器必须依据当前布局和持久阶段重试幂等操作，
不能把超时直接解释成迁移失败或再次创建第二个计划。

## 运行身份的处理

迁移工具不要改变 run_id、step_id、operation_id 或 event_id。改变这些身份会让回执和去重失效。如果需要生成一个迁移动作，使用新的 command_id，并在审计中引用原运行。

旧运行使用旧 flow_version。迁移后的运行使用新 flow_version。二者的输出可以通过适配器映射，但不能让一个版本的检查点伪装成另一个版本。

## 常见失败

最常见的失败是忘记等待中的 Timer、只迁移父流程不迁移子流程、丢失 compensation stack、删除旧 provider binding、把旧 Scheme token 交给新 VM、把旧事件游标当成新流游标。迁移前逐类扫描，逐类验证。

+
## 升级演练的详细步骤

先复制一份脱敏数据，包含已完成、Running、Waiting、Unknown、CompensationPending 和旧 Scheme continuation。新版本只读打开。逐个比较身份、revision、版本和摘要。

然后只允许一个新 Worker 领取，旧 Worker 继续运行。观察新 Worker 是否拒绝不属于自己的版本。最后停止旧 Worker，接管一个 Waiting 运行和一个 Unknown 运行，分别验证 Timer 和 operation receipt。

## 迁移后的用户体验

迁移期间用户不应看到内部版本变化。Waiting 继续显示原来的业务动作，Unknown 继续显示正在核查。若迁移无法完成，显示需要人工处理，而不是“系统错误”。

## 回滚后的数据

回滚后读取新版本已经写入的事件和检查点。若旧程序无法读某字段，确保它不会覆盖整条记录。更安全的做法是旧程序只读等待中的旧运行，所有新格式记录留给新程序恢复。

+
## 迁移作业的示例

迁移工具先创建一个只读快照，列出运行、节点、等待、版本和操作。审批人选择一个小批次。工具为每个运行生成 command_id，锁定当前 revision，执行转换，再写入 MigrationReceipt。

MigrationReceipt 保存原版本、新版本、转换摘要、迁移人和时间。恢复器读取 receipt 后才允许继续。迁移中断时，第二次执行使用相同 command_id，检查已经完成的步骤，避免重复转换。

## 迁移失败的用户处理

某个运行不能迁移时，用户看到“当前申请需要人工处理”，而不是“数据损坏”。客服可以查看迁移原因和下一步。运维不能直接复制一条新的运行替代原运行，因为 operation_id、审批和补偿都会丢失。

## 兼容窗口

兼容窗口包含旧 Worker、旧 API 客户端和新 Runtime。窗口内只增加字段，不删除旧字段，不改变状态含义。窗口结束时先扫描旧客户端版本，再关闭旧入口。

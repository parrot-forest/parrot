# 代码一致性审计：文档写什么，代码就应该能找到什么

这篇给维护者使用。它不把设计愿望写成现状，也不把某一次测试结果当成永久承诺。每次 API 或文档修改，都按同一套方法检查。

## 先确定源码基线

记录当前 Git 提交、Cargo.lock、Rust toolchain 和启用特性。文档中的源码链接应指向当前仓库相对路径。不要把个人绝对路径写进手册，不要把临时测试目录、机器地址或个人分支写成公共入口。

API 索引来自当前源码生成。它只能说明公开符号存在，不能说明所有后端都支持相同语义。接口稳定性要同时看签名、错误、默认实现、特性条件和消费者测试。

## 逐层检查依赖

Core 检查是否依赖 Actor、Provider、MCP 或 Scheme VM。Core 只允许通用值、图、Schema、事件、能力、预算和错误。

Runtime 检查 NodeExecutor、NodeContext、NodeOutcome、RunRequest、RunResult、CheckpointStore、TimerStore、EventStore、OutboxStore 和 LeaseStore 是否仍然是存储无关的。

应用检查是否平级。Workflow 不应把 Decision 的规则结构写进通用 Runtime。Decision 不应把 FSM 的状态存储当成自己的核心类型。Agent 不应让 Provider 错误泄漏到 Core。

适配器检查依赖方向。Actor adapter 可以依赖 Parrot Actor，Scheme adapter 可以依赖 parrot_scheme，FSM adapter 可以依赖 FSM backend。反过来不应该发生。

## 逐个对照公开类型

审计表至少包含：

|类型|源码位置|文档是否解释|失败语义|稳定性|
|---|---|---|---|---|
|FlowDefinition|Core graph|是|构建失败|锁版可用|
|NodeExecutor|Runtime|是|NodeError、Unknown|锁版可用|
|NodeOutcome|Core|是|Completed、Waiting、Unknown 等|锁版可用|
|CheckpointStore|Runtime|是|CAS、Fenced|契约锁版|
|ProviderError|Provider API|是|NotDispatched、Unknown 等|锁版可用|
|DeliveryReceiptStatus|Actor adapter|是|Accepted、Completed、Unknown|慎用，需适配器验收|
|FsmRequest|FSM adapter|是|后端错误和未知结果|慎用，需后端验收|
|SchemeWireEnvelope|Scheme API wire|是|WireError|协议锁版|
|ResidentSchemeNode|Scheme adapter|是|AdapterError、恢复错误|慎用，需 VM 验收|

如果文档写了一个源码没有的字段，删掉或明确写成概念字段。如果源码增加了枚举分支，文档必须说明旧调用者的处理方式。

## 检查最容易骗人的表述

“支持取消”必须找到取消句柄传递、远端取消和迟到回执测试。只有本地 future 被 drop，不足以证明外部操作被撤回。

“支持恢复”必须找到持久检查点、操作号、查证入口和重启测试。只有同一进程再次调用，不算恢复。

“支持幂等”必须找到稳定 key、相同 key 相同内容重放和相同 key 不同内容冲突。只有数据库唯一键，不一定是业务幂等。

“支持多媒体”必须找到能力位、媒体授权、大小限制、格式处理和恢复时的引用生命周期。只把图片放进 JSON，不算视频和音频支持。

“支持概率”必须找到随机源、样本预算、结果摘要和 replay 规则。只返回一个浮点数，不算可审计概率。

“Scheme 双向桥接”必须找到 Datum、HostReference、PendingToken、resident runtime 和恢复授权。JSON encode/decode 不能代替原生桥接。

## 文档链接检查

构建文档时检查：

- 所有内部链接能打开。
- 所有源码路径存在。
- 所有代码命令对应真实 package 或 example。
- 没有个人绝对路径。
- 没有进度编号、临时收据、机器 IP 或内部目录说明。
- WebSearch 章节没有被本专题改写。
- 移动端没有横向溢出。

执行：

```sh
npm run build --prefix documents/tools
npm test --prefix documents/tools
git diff --check
```

## API 与示例同步

每增加一个公开字段，至少更新三处：

1. API 使用指南中的字段说明。
2. 开发者手册中的构造或调用示例。
3. 错误和迁移章节中的兼容说明。

每增加一种运行状态，增加正常、恢复和边界测试。每增加一种外部适配器，增加未派发、已派发未知、重复回执、取消和版本不匹配测试。

## 发现冲突时怎么处理

如果文档和代码冲突，先以源码行为为准，再决定代码是否需要修改。若 API 已被应用使用，优先保留兼容入口并增加新入口。若是文档虚构了不存在的能力，直接删掉承诺，补上当前可用的替代方案。

如果代码已经实现但没有测试，标记为“已实现，待验证”，不要写成生产可用。如果测试只覆盖内存后端，不要推断 PostgreSQL、远程 Actor 或原生 Scheme 也通过。

## 发布前裁定

审计最终输出四个列表：

- 可以直接使用的稳定入口。
- 固定版本后可以使用的接口。
- 需要目标环境验收的适配器。
- 不允许新代码继续使用的兼容入口。

每个列表都要给源码路径、示例路径和最小验证命令。没有证据的能力保持待验证。这样文档才能帮助开发者做决定，而不是制造过度承诺。

+
## 文档审计的实际工作流

每次修改代码后，先用 ripgrep 找新增和删除的公开类型，再检查相关章节。不要先写结论再找证据。

```sh
rg -n 'pub (struct|enum|trait|fn)' crates/parrot-orchestration crates/parrot-agent crates/parrot-workflow crates/parrot-decision crates/parrot-fsm
rg -n 'NodeExecutor|NodeOutcome|ProviderError|FsmRequest|SchemeWireEnvelope' documents/orchestration
```

逐个打开源码，确认路径和字段。代码示例只使用真实构造方式。无法在当前特性下编译的示例，明确标出需要的 feature，而不是让读者复制后才发现缺依赖。

## 语义审计

检查文档是否把以下词写清楚：

- Accepted：接纳，不等于完成。
- Waiting：等待外部条件，不等于失败。
- Unknown：结果未确认，不得盲目重试。
- Cancelled：控制状态或最终状态，要看 API 位置。
- Completed：只有满足业务完成合同才使用。
- Fenced：写权失效，旧 Worker 必须停止。
- Conflict：基于旧版本写入被拒绝。

这些词如果只在错误章节出现，开发者在主流程中仍然容易误用。每个调用示例旁边都应说明成功条件和故障后动作。

## 示例审计

每个示例检查：

1. 依赖是否写全。
2. Tokio 或运行时别名是否来自实际工程。
3. 结构体字段是否与源码一致。
4. 错误是否被吞掉。
5. 取消后是否释放任务。
6. 外部操作是否有 operation_id。
7. 输出是否经过 Schema。
8. 代码是否能在干净工作区编译。

示例的第一目标是帮助读者理解，第二目标才是展示完整配置。复杂生产装配可以拆成多个小示例，避免读者面对几百行代码找不到关键点。

## 稳定性审计

稳定性分级不是对未来的承诺，而是对当前使用方式的建议。稳定入口必须有明确 crate、模块和最小用例。锁版可用必须固定版本并验证升级。实验接口必须写明依赖的后端、feature 和平台。不推荐新用必须给出替代入口。

应用迁移风险要按影响面描述：

- 只影响编译的字段变化。
- 影响运行语义的枚举变化。
- 影响检查点读写的存储变化。
- 影响外部操作的 operation_id 变化。
- 影响权限和能力的策略变化。
- 影响 Scheme 值和恢复的协议变化。

## 代码和手册的持续门禁

手册构建必须运行：

```sh
npm run build --prefix documents/tools
npm test --prefix documents/tools
git diff --check
```

Rust 侧至少运行 Core、Runtime 和适配器的定向测试。修改公共 trait 后运行 workspace check。修改 wire、存储和恢复后运行故障注入和独立消费者。

如果测试环境不可用，记录“待验证”，不要把编译成功写成生产验收。代码审计的价值在于保留边界，而不是把所有栏目都涂成绿色。

## 读者反馈的处理

读者指出“这个示例跑不起来”时，先在干净目录复现。若是 API 变更，更新示例、API 章节和迁移章节。若是环境问题，写清 Rust 版本、feature、数据库或系统依赖。

读者指出“这里像是成功但其实只是接纳”时，优先补状态定义和故障场景。编排文档最重要的不是把每个类型都列出来，而是让调用方知道什么时候可以继续，什么时候必须停下来查证。

+
## 审计产物的格式

每次检查输出源码提交、检查日期、检查命令、发现、修复、未验证项和影响范围。发现应引用源码路径和公开类型，不使用个人目录。未验证项必须说明阻塞原因。

## 防止误导读者

不要写“支持所有数据库”，应写“Runtime 通过 Durable trait 支持后端，具体后端需要通过 CAS、fencing、Timer 和故障测试”。不要写“取消保证外部停止”，应写“Runtime 停止等待并请求远端取消，外部结果仍需回执确认”。

不要写“多媒体已支持”，应写清支持的输入能力、媒体引用生命周期、大小限制和 Provider 实际能力。不要写“可重放”，应说明重放是否调用外部系统、是否使用固定事实和随机源。

## 版本控制

文档和代码在同一次提交中更新。源码链接用相对路径，不写机器绝对路径。示例命令固定 package 和 feature。构建工具只检查当前手册和当前源码，不读取个人工作区或临时报告。

+
## 每季度的 API 复核

抽取真实消费者的依赖路径，检查它们是否直接使用内部模块、兼容类型或存储布局。对每个高风险入口给出迁移目标和负责人。再用独立消费者重新编译稳定入口。

## 每次故障后的文档更新

故障报告中的新状态、新错误和恢复动作如果会被应用使用，就更新 API、开发者、运维和场景四个章节。只更新排障记录而不更新使用指南，下一次故障仍会重复发生。


+
## 审计的反例库

保留几类反例帮助审查新章节：把 Accepted 写成 Completed，把 timeout 写成未执行，把 JSON 写成 canonical Datum，把 heartbeat 写成业务进度，把模型 JSON 写成业务批准，把概率结果写成事实，把数据库唯一键写成业务幂等。

每次新增一篇教程，都搜索这些词，检查上下文是否给出正确边界。

## 读者可以直接执行的检查

从手册首页打开每个专题，复制第一条命令，确认路径存在。点击每个源码链接，确认仍指向当前 crate。用移动宽度打开长表格，确认没有横向滚动遮挡。构建失败时，先修文档链接再提交代码。

+
## 从读者角度审查

打开一篇教程，问一个刚入项目的开发者能否知道第一步运行什么、结果是什么、失败后怎么办。若需要跳到隐藏的内部文件才能理解，说明教程没有完成自己的工作。

代码示例要少而完整。表格只保留能帮助选择的字段。每个章节结尾给出可以实际执行的练习或检查，不用抽象口号收尾。

## 从维护者角度审查

修改源码后搜索影响的类型、错误、枚举和示例。构建页面检查链接。运行最小示例。最后看读者是否会误解 Accepted、Unknown、Cancelled、Completed 和 Fenced。


+
## 审计报告的示例结论

“Core 的图和值契约与当前源码一致，Runtime 的 NodeExecutor 默认取消实现已在手册中说明。Actor、Provider、MCP、Durable、FSM 和 Scheme 的具体后端仍按目标环境验收。文档没有把 Accepted、Unknown 或 JSON projection 写成业务完成。”

这种结论比“功能全面支持”更有用。读者知道能直接用什么，也知道还要验证什么。

## 审计自动化

可以把禁止字符串、源码链接存在、标题结构、代码块语言和页面链接加入脚本。脚本失败时返回非零。API 索引变化时输出新增、删除和改动的公开符号，提醒维护者更新章节。

自动化不能判断业务语义是否正确，因此还要保留人工阅读和独立消费者测试。

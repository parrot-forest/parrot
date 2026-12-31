# 测试与运维手册：出了问题先保护现场

线上排障最忌讳的动作是直接重跑、直接删锁、直接改状态。这篇按值班顺序写，先定位，再查证，最后恢复。

## 第一个命令看什么

值班入口先记录 run_id、tenant_id、application_id、runtime_id、flow_version、step_id 和 trace_id。再读取 RunInspection，观察状态、活动节点、最近事件、检查点 revision、fencing token、预算和等待键。

如果运行是 Unknown，先停止自动重试。Unknown 是保护现场的状态。只有查到外部回执，或者由有权限的人工确认“未派发”，才能推进。

## 运行卡在 Accepted

Accepted 通常表示请求已经进入队列或启动记录。检查：

- Worker 是否在线。
- Node kind 和 version 是否已注册。
- 租约是否过期。
- capability 是否被撤销。
- 是否已经有另一个 Worker 领取。
- 父 deadline 是否已过。

发现已有 operation_id 时，不要从入口重新发起。检查 dispatch receipt 和业务回执。队列清空后仍无法推进，记录最后一条事件和租约代次，再决定是否接管。

## 运行卡在 Waiting

先确认等待类型。Timer 看 timer_id 和到期时间。WaitEvent 看 waiting_key 和收件箱。HumanTask 看 task_id、审批人和期限。Subflow 看 child_run_id。它们的恢复入口不一样。

收到事件后状态不变，通常是事件作用域、版本、租户或消费者不匹配。事件重复时，查看 event_id 和内容摘要。不要直接插入一条“看起来相同”的事件，因为内容冲突可能被掩盖。

## 运行处于 Unknown

Unknown 的排障顺序：

1. 从检查点取得原 operation_id。
2. 查原目标系统的业务回执。
3. 核对请求摘要、金额、租户、业务对象和版本。
4. 核对费用和计量。
5. 在仍有权限的租约下提交 resolution。
6. 提交回复丢失时重新读取，不再发送业务请求。

没有权威回执时保持 Unknown，必要时转人工。不要用网络连接状态、HTTP 断开或本地日志推断外部结果。

## Actor 排障

Ask 超时先查 request_id。Tell Accepted 后没有 Completed，查 delivery receipt 和目标 Actor 的业务日志。Stream 中断查 stream_id、最后确认序号、终帧和接收端状态。

旧 Worker 返回迟到回执时，检查 actor binding version 和 delivery attempt。旧回执不能覆盖新版本的完成结果。取消请求本身也需要回执，不能把“cancel 已发送”写成“远端已取消”。

## Agent 和 MCP 排障

模型输出异常时保存 request_id、provider_id、finish_reason、usage 摘要和能力快照。不要保存完整敏感 prompt 或媒体 URL。MCP 工具重复时按 tool_operation_id 查询，比较输入摘要和租户。

媒体读取失败要区分来源不可用、授权过期、格式不支持、大小超限和 Provider 不支持。把所有情况变成“模型看不懂”会让业务无法补救。

## Durable 排障

CAS 冲突表示有另一个写者先推进了版本。先重新读取，不要覆盖。Fenced 表示 lease 或 token 已失效，旧 Worker 应停止写入。Timer ack 被拒绝时检查是否已经被接管。Outbox 重复发布时检查幂等键和接收端去重。

文件存储排障需要检查 fsync、临时文件、rename 和锁拥有者。数据库存储排障需要检查事务、锁等待、时钟、主库和副本。不要把延迟副本作为运行控制的权威来源。

## 观测最小集合

指标至少包括：

- 接纳数、完成数、失败数、Unknown 数。
- Waiting 按 Timer、Event、HumanTask、Subflow 分类。
- CAS 冲突和 Fenced 次数。
- Outbox 积压和重放次数。
- Timer 到期延迟和接管次数。
- Actor ask、tell、stream 的首响应和终态延迟。
- Provider token、媒体字节、工具次数和费用。
- Decision 命中规则和事实失败。
- FSM 转移拒绝和 replay。
- Scheme pending token 数和恢复失败。

日志用结构化字段，敏感内容脱敏。追踪系统用于串联请求，不用来替代 Durable 记录。

## 关停顺序

先停止新运行接纳，再停止 Timer claim、Outbox drainer 和 Worker claim。等待已领取工作完成或进入 Unknown。最后关闭 Provider、Actor 和 Scheme runtime。关停超时后，保留操作号和租约，不要直接删数据。

启动时先恢复租约和未决操作，再开放新接纳。检查点、事件和回执读取成功后才允许恢复等待节点。

## 备份和恢复

备份要覆盖检查点、事件、Outbox、Timer、HumanTask、Subflow、Compensation、审计和幂等记录。恢复后核对事件序号、游标、摘要和 namespace。只恢复检查点不恢复业务回执，会让 Unknown 永远无法结算。

恢复演练要在隔离租户执行。先恢复只读，再恢复写入。随机抽取已完成、Waiting、Unknown、Cancelled 和补偿中的运行比较结果。

## 什么时候升级为人工处理

以下情况应停止自动推进：

- 外部写操作没有权威回执。
- 回执和原请求摘要不匹配。
- 两个不同结果都声称同一个 operation_id。
- lease 和 fencing token 已失效。
- 策略、流程或机器版本无法确定。
- 预算计量缺失，无法确认费用。
- 事件内容冲突。
- 迁移函数没有覆盖当前等待状态。

人工处理也要生成审计记录。人工确认“未发生”必须由有权限的人在正确的业务系统中核对，不是简单点一个按钮。

## 日常巡检

每天查看 Unknown、长时间 Waiting、Outbox 积压、Timer 过期未领、CAS 冲突、Fenced、失败补偿和媒体下载错误。按租户和版本分组，避免高流量租户掩盖小租户问题。

每次发布后重点观察新版本与旧版本的状态分布。新版本的 Unknown 突然升高，优先暂停灰度并保护未决操作。

+
## 快速判断表

|看到的现象|第一步|不能做的事|
|---|---|---|
|Accepted 很久|看领取者和启动票据|重新提交同一业务请求|
|Waiting 不动|确认等待类型和身份|直接把状态改成 Completed|
|Unknown 增加|查原 operation_id|把 Unknown 批量标成 Failed|
|Fenced 增加|停止旧 Worker|让旧 Worker 继续重试写入|
|Outbox 积压|看 drainer 和下游回执|删除未发送记录|
|Timer 过期|查 claim 和租约|重新生成 timer_id|
|Stream 缺块|查最后确认序号|直接接受终帧|
|Provider 费用缺失|查供应商用量|把费用记为零|
|MCP 重复调用|按 tool_operation_id 对账|只凭模型消息重跑工具|

## 运行检查

一个运行的排障记录应包含：

```text
tenant / application / runtime / run
flow_version / node / step / attempt
status / revision / fencing_token
operation_id / request_id / event_cursor
deadline / budget / capability_generation
```

少一个关键身份，后面的查询都可能命中错误记录。特别是 operation_id 不应从日志文本复制，应该从检查点或回执中取得。

## 进程关停演练

发送停止信号后，先停止新运行接纳，再停止 Worker claim。等待已领取的工作结束或进入可查证状态。Timer scheduler 和 Outbox drainer 最后停止，因为它们会产生新的外部交付。

如果关停超时，不要删除 lease。下一次启动由恢复器处理过期 lease。保留 shutdown report，列出仍在运行、仍在等待和仍未确认的操作。

## 备份演练

恢复前先把存储切成只读。读取检查点、事件、outbox、Timer、人工任务、子流程、补偿和幂等记录。比较事件序号是否连续，检查点 revision 是否能在事件中找到对应变更。

只恢复最终检查点而没有事件和回执，会让排障失去上下文。只恢复事件而没有幂等记录，会让恢复器无法判断某个 operation_id 是否已经处理。

## 资源问题

CPU 高先看节点类型和队列，不要直接扩大并发。内存高先看 Stream 缓冲、媒体下载和未确认 outbox。磁盘高看事件保留、日志、临时媒体和文件锁。数据库慢看 CAS 冲突、锁等待、连接池和 namespace 条件。

慢消费者应该产生背压。无限扩展缓冲只能把延迟变成内存问题。媒体和流式输出必须有字节预算。

## 人工处理单

人工介入记录原状态、检查点 revision、操作号、查询结果、决定人、决定时间和后续命令。人工确认“未发生”时，需要在业务系统查到明确的未接收或已撤销证明。没有证明只能选择继续等待或拒绝自动推进。

人工操作不能直接改存储 JSON。通过控制面命令完成，并由 Runtime 再次检查租户、版本、能力和 lease。

+
## 运行告警的分级

P0 是可能重复扣款、重复发货或跨租户读写。立即停止相关 Worker 和自动重试，保护 Unknown 记录。P1 是大量 Fenced、CAS 冲突、Outbox 堵塞或 Provider Unknown 上升。停止扩大流量，保留恢复入口。P2 是单租户延迟、媒体过期和工具限流，按业务策略处理。

告警消息包含 run、tenant、operation 和版本摘要。不要把完整用户输入和媒体内容放入告警。

## 复盘

故障结束后复盘五件事：故障窗口是否被准确命中，是否出现重复副作用，哪个证据缺失，哪个自动动作应该被禁止，哪个指标应该增加。把修复写成可重复的测试，而不是只写值班手册。

+
## 观察恢复进度

恢复器每轮记录发现了多少运行、多少可直接完成、多少需要查询、多少保持 Unknown、多少因权限或版本拒绝。这样运维人员能看出系统是在工作，还是只是在不停扫描。

恢复查询应有并发上限和单次 deadline。某一个外部服务卡住，不能阻塞所有租户。成功的证明写入后再推进检查点，写入失败保留原状态。

## 例行演练

每个发布周期做一次 Timer 接管、Outbox 重复、Actor 迟到回执、Provider 首块断线、MCP 工具未知和 Scheme token 恢复。演练数据使用专用租户，完成后清理外部测试账本。


+
## 日志和隐私

日志保留身份和摘要，不保留 token、签名 URL、原始 prompt、媒体内容、完整工具参数或审批理由原文。需要调试时由授权人员通过 operation_id 查询受保护的详情。

## 告警去重

同一个运行的重复 Unknown 告警应合并，但不能合并不同 operation_id。告警恢复后保留关闭原因。告警系统本身的重试不能触发业务重试。

## 运维变更

修改 retention、budget、capability、provider routing 或 actor binding 都应生成控制记录。变更生效时间和影响范围可供恢复器读取。临时命令到期自动失效。

+
## 事故处理的十分钟

第一分钟停止自动重试并保存 run、operation 和版本。第二分钟确认是本地、传输、外部业务还是提交问题。第三到五分钟查询回执和账本。第六到八分钟决定恢复、等待或人工。最后两分钟记录动作和下一次检查时间。

不要在十分钟内同时重启所有服务。先保护未知操作，再恢复没有外部副作用的节点。

## 运行回放

只读回放读取事件和检查点，不调用 Provider、Actor、MCP 或 Scheme 外部动作。需要重新执行时创建新 run，避免把回放变成业务重试。

## 值班交接

交接说明当前 lease、下一次恢复时间、未决 operation、已确认回执、缺失证据和禁止动作。不要只写“继续观察”。

+
## 故障手册的使用方式

故障发生时先找到对应现象，再执行第一步查询。查询结果决定进入恢复、等待或人工路径。不要跳到最后的“重试”步骤。每个章节只描述能安全执行的动作，破坏性动作必须由授权控制面执行。

## 数据一致性排查

同时查看 Runtime checkpoint、EventStore、Outbox、外部业务账本和审计。五处结果不一致时，按 operation_id 和时间线排序。不能用其中一处覆盖其他四处。

## 长时间 Waiting

长时间 Waiting 先判断是正常业务等待还是调度器失效。Timer 看最近 claim，Event 看收件箱，HumanTask 看任务期限，Subflow 看子运行。超过期限后按业务策略升级，不要直接改状态。

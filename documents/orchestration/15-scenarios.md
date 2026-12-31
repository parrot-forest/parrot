# 场景手册：从一笔维修申请走完整链路

这里用一条维修申请把前面的组件串起来。用户提交设备编号、照片和语音，系统查询保修，判断风险，需要时请求工程师审批，最后启动维修子流程。每个场景都给出开始条件、关键身份和预期结果。

## 场景一：顺序图和输入校验

输入是：

```json
{
  "device_id": "  dev-42 ",
  "description": "机器启动后立即停止"
}
```

第一节点去掉 device_id 两端空格，第二节点检查是否为空，第三节点创建保修查询。测试空字符串、全是空格、超长编号和非法字符。错误应该在入口或第一个节点被拒绝，不要等到远程服务才返回 400。

检查点应保存原始输入摘要和规范化后的值。这样用户看到的是友好错误，审计仍然能确认系统处理的是哪一份请求。

## 场景二：并行查询和 Join

把设备档案查询和保修查询并行执行。设备档案返回后，保修服务仍在等待。流程状态应是 Waiting 或 Running，不能提前进入风险决策。两个分支完成后用 All Join。

再让保修查询失败，分别测试 All、Any、FirstSuccessful 和 Quorum。只有选择允许失败的策略时，流程才可以继续。Join 输出要带来源，后继节点不能把两个同名字段混在一起。

## 场景三：Decision 解释和人工分流

Decision 输入包含设备年龄、保修状态、历史故障次数和外部风险事实。规则输出 auto_repair、need_review 或 reject。界面显示命中的规则和缺失事实，审计记录保存策略版本和事实摘要。

把设备年龄设为阈值前一、等于阈值和阈值后一。确认业务是大于还是大于等于。让外部风险事实超时，确认系统进入 need_review 而不是 reject 或 auto_repair。

## 场景四：FSM 维护状态

FSM 状态从 Submitted 到 Checking，再到 WaitingApproval、Approved、Repairing 和 Closed。只有 Approved 可以进入 Repairing。Submitted 直接 Close 应被拒绝并记录原因。

如果维修路线有概率延迟，FSM 计算分布，Decision 以风险阈值选择是否人工。概率结果记录 seed、samples 和 replay digest。重复同一个请求时查原 operation_id，不重新抽样。

## 场景五：Agent 读取多媒体

Agent 使用照片判断是否有明显损坏，使用语音提取用户描述。先检查 Provider 的 image_input 和 audio_input。视频若不支持，明确提示用户补充照片或走抽帧流程。

让媒体引用在模型请求前过期，流程应进入补件。让模型在第一个 Delta 后断线，保持 request_id 和 Unknown。工具调用已经完成时，重启后按 tool_operation_id 查询，不重复调用。

## 场景六：MCP 查询保修

MCP 工具输入是 device_id，输出是 warranty_status、expiry_date 和 source_version。工具目录指定版本、输入输出 Schema、超时和费用。模型给出额外字段时，参数校验应拒绝。

重复相同 tool_operation_id 和相同参数返回同一结果。相同 id 不同参数返回冲突。让工具服务在执行后断开，流程保持 Unknown，恢复器查询原工具回执。

## 场景七：Actor Ask 与 Tell

设备档案服务用 Ask 返回型号和序列号。维修通知服务用 Tell 接收任务。Ask 回复丢失时查 request_id。Tell Accepted 后不能把通知当成已送达用户，除非业务回执说明送达。

通知服务可以在后台完成。流程若只需要“已入队”，就以 Accepted 结束节点；若必须确认用户收到，就等待 Completed 或独立送达事件。

## 场景八：Durable 和重启

在保修查询写入外部测试服务后，进程在提交检查点前退出。新进程恢复时先查 operation_id。已完成则提交同一个输出，未确认则保持 Unknown。

同时启动两个恢复 Worker。一个获得 lease，另一个应看到 Fenced 或冲突。旧 Worker 恢复后不能覆盖新 Worker 的检查点。

## 场景九：Scheme 宿主

Scheme 发起同一条维修申请。Datum 保留设备编号、符号和列表结构。流程进入人工等待时返回 PendingToken。重启后按 token 读取 continuation，检查 flow version、tenant、capability generation 和 deadline。

在等待期间撤销媒体读取能力，Resume 应被拒绝。撤权不会重新调用模型，也不会删除原操作记录。

## 场景十：多租户和灰度

租户 A 使用新策略和新 Provider，租户 B 继续使用旧版本。两边使用相同设备编号和显示单号，结果仍然必须完全隔离。观察按 tenant、application、flow_version 和 provider_id 分组。

灰度期间让新版本触发一次 Unknown，确认恢复路径与旧版本分开。撤回新版本后，已经在途的旧运行继续使用原 binding，新申请回到旧路由。

## 场景十一：补偿

维修流程已预留配件，随后发货失败。补偿节点释放原配件批次。释放操作回执丢失时，先查补偿 operation_id。补偿未确认时，不关闭订单，也不再发起第二次释放。

故意让一个未执行的节点出现在失败分支，确认补偿栈没有它。补偿是已生效动作的反向账本，不是所有失败节点的集合。

## 场景十二：最终验收

完整运行至少记录：

- 输入和 Schema 摘要。
- 每个节点的 step、attempt 和 operation_id。
- 每次预算预留与结算。
- Timer、Event、HumanTask、Subflow 的身份。
- Actor、Provider、MCP、FSM 和 Scheme 的版本。
- 最终输出、审计摘要和未决操作。

最后做一次全链路重放。正常路径、外部失败、回执丢失、取消、恢复和灰度各有一份样本。结果只有在业务账本、流程状态和审计记录三者一致时才算完成。

+
## 场景十三：付款回执晚到

流程在付款节点返回 Unknown 后暂停。银行稍后发送成功回执。恢复器按原 operation_id 查询并核对金额、币种、订单和租户。匹配后只提交一次 Completed。晚到的失败回执不能覆盖已经核实的成功终态。

## 场景十四：两个分支一个成功一个未知

库存分支完成，付款分支未知。Join 不能把整个运行当成成功。库存结果保留，付款操作进入查证。恢复付款后再重新计算 Join。不要重跑库存，因为它已经完成并且可能有外部副作用。

## 场景十五：人工审批和取消同时发生

审批人正在提交，用户点击取消。两条命令按运行 revision 竞争。先提交成功的一方得到业务决定，另一方看到冲突并重新读取。若审批已经提交，取消只能影响后续未开始步骤，不能伪造审批未发生。

## 场景十六：子流程和父流程不同版本

父流程版本 3 启动子流程版本 7。部署版本 8 后，新父流程使用子流程 8，旧父流程仍等待版本 7。子流程结果必须带自己的版本，父流程按关系记录中的版本校验，不能只看节点 id。

## 场景十七：概率结果进入人工阈值

FSM 返回风险 0.72，Decision 阈值为 0.70，流程转人工。重放时使用相同 seed、samples 和 definition_version。阈值改成 0.75 只能影响新策略版本，不应改变旧运行的历史决定。

## 场景十八：Provider 首块后断线

Agent 已收到部分文本，Provider 连接断开。流程保留 request_id 和已收到内容摘要。恢复器查用量和工具回执。若供应商不能确认完整响应，结果为 Unknown，不能重新跑整轮对话造成双重费用。

## 场景十九：MCP 工具完成后模型断线

工具已经写入测试系统，模型回复丢失。重启后根据 tool_operation_id 读取工具结果，把结果补回模型上下文。工具不能因为模型再次请求而执行第二次。

## 场景二十：Scheme 继续时撤权

Scheme 过程返回 PendingToken，管理员撤销媒体读取能力。恢复时 token 仍可解析，但 capability generation 不匹配，Resume 被拒绝。原操作保持可查证，不能通过新 VM 绕过撤权。

## 场景二十一：灰度和回滚

租户 A 使用新流程，租户 B 使用旧流程。新流程产生 Unknown 后，暂停扩大灰度。A 的旧运行继续按旧 binding 恢复，B 不受影响。回滚只改变新运行路由，不覆盖已在途运行的版本。

## 场景二十二：租户隔离

两个租户使用相同 run_id、显示订单号和 device_id。查询、事件、缓存、Session、MCP Fact、Actor receipt 和 Scheme continuation 都必须带 tenant_id。任何一层省略租户，测试就应失败。

## 场景二十三：媒体引用失效

流程重启后图片引用过期。Agent 节点返回需要补件，不把媒体当成 null。Workflow 创建 HumanTask 或 WaitEvent，用户补交新媒体后以新媒体 id 继续，旧引用仍保留在审计摘要中。

## 场景二十四：补偿本身未知

发货成功，释放配件的补偿请求未知。流程状态是 CompensationPending，不是 Completed。恢复器查原补偿 operation_id。确认释放成功后才能关闭订单，确认失败则进入人工处理。

+
## 场景二十五：旧流程中的 Scheme continuation

旧流程在 Scheme 中等待外部事件，部署了新 template。旧 token 仍绑定旧 template。系统继续使用旧 template 恢复，或执行经过审查的迁移。直接交给新 template 可能改变局部变量和 PendingToken 语义。

## 场景二十六：Decision 事实缓存跨租户

租户 A 和 B 使用相同 subject id。事实缓存键必须含 tenant。故意删除 tenant 后运行测试，必须能观察到错误，说明测试确实保护了隔离。

## 场景二十七：Actor 旧回执到达

Actor 版本 1 的回执晚到，当前运行已经切换到版本 2。适配器比较 binding version 和 operation_id，拒绝旧回执推进新步骤，但保留它供审计和人工对账。

## 场景二十八：长 Activity 心跳正常但业务无进展

Worker 持续 heartbeat，但外部服务没有状态变化。heartbeat 不能让流程永久 Running。Activity 还要有业务进度或最大运行时间，达到上限后进入恢复或人工路径。

+
## 场景二十九：规则版本和 FSM 版本同时升级

旧运行记录 policy version 4 和 definition version 2。新运行使用 policy version 5 和 definition version 3。两个版本必须在同一部署清单中明确配对。不能单独把规则升级而保留一个不兼容的状态机。

## 场景三十：Outbox 和事件同时延迟

节点检查点已经完成，事件消费者和 Outbox drainer 都暂时停止。运行结果仍然是 Completed，外发通知和观察流稍后补齐。恢复时不能因为用户还没收到通知就把运行改回 Running。

## 场景三十一：租户预算耗尽

一个租户达到外部调用预算，新的 Agent、MCP、Actor 和 FSM 操作都被拒绝或等待。其他租户继续运行。预算错误应能显示剩余额度和重置时间，不能泄露其他租户的计量。


+
## 场景三十二：事件重复且内容不同

同一个 event_id 先到保修有效，后到保修无效。消费者接受第一条后，对第二条返回冲突，流程不被后来的消息改写。人工界面显示事件冲突，要求查生产者。

## 场景三十三：Timer 和外部事件同刻到达

流程规则明确谁优先。调度器和事件收件箱都记录自己的 claim。先到的控制结果不能偷偷删除另一个等待记录。恢复器根据逻辑时间和业务规则处理，必要时转人工。

## 场景三十四：Provider 费用超过预算

Provider 返回完成但费用超过预留。Runtime 不发布业务完成，保留响应、用量和费用，进入预算异常路径。费用核对完成后才决定是否采纳输出。

## 场景三十五：恢复过程中再次部署

恢复 Worker 发现流程版本被退休，停止派发并报告版本错误。部署系统先保留旧 Worker 或迁移计划，不能让恢复器自动选择最新版本。

+
## 场景三十六：共享 Actor Runtime 的隔离

租户 A 的模型节点和租户 B 的通知节点共享 Actor Runtime。两个运行同时发送消息，目标、mailbox、receipt 和预算都按租户隔离。故意把租户字段删掉，测试必须发现错误。

## 场景三十七：专用 Runtime 的停机

Agent 专用 Runtime 先停止接纳，再等待流式响应和工具回执。Workflow Runtime 仍然可以执行审批和 Timer。两个 Runtime 的故障域互不影响，但共享 Durable 命名空间仍按租户隔离。

## 场景三十八：Decision 和 Workflow 的重放

重放流程时使用原策略版本和事实快照。Decision 只重建结果和解释，不再次调用 MCP。Workflow 根据原决定选择原节点，外部操作只读取回执。

+
## 场景三十九：补偿失败后再次恢复

补偿节点返回 Unknown，运行进入 CompensationPending。重启后恢复器查补偿 operation_id。若已成功，提交补偿完成；若明确失败，保留原失败和补偿失败；若无证据，继续人工路径。

## 场景四十：同一请求重复提交

用户用相同 request_id 重复提交运行。Runtime 返回原 Accepted 或原 RunResult，不创建第二个 run。相同 request_id 不同输入返回冲突。

## 场景四十一：策略撤回时的 Waiting

运行已经固定 policy version 4 并等待事实。管理员撤回 version 4。运行仍可用原版本完成，除非撤回规则明确禁止恢复。新运行选择新版本。撤回行为本身写入审计。

## 场景四十二：长流关闭

Stream 正常发送终帧后关闭，运行 Completed。接收端提前关闭，运行 Unknown。生产者收到取消并释放缓冲。恢复时只从最后确认序号继续。

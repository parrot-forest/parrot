# Agent、Provider、MCP 和多媒体：把模型调用放进可恢复的节点

这篇从一个客服工单开始。用户上传一张照片、一个短视频和一段语音，Agent 先判断工单类别，再调用 MCP 查询设备保修，最后输出结构化的处理建议。你会看到 Provider、Session、MCP、媒体能力和预算各自负责什么，也会看到为什么“模型返回了 JSON”还不能直接进入业务写入。

## Provider 是抽象，供应商是装配

[Provider trait](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs) 只关心模型调用合同。它有 id、capabilities、complete 和 stream_into。公司级模型网关、供应商原生客户端和测试替身都实现同一层接口。

`ModelRequest` 包含 request_id、model、messages、tools、output_schema、max_tokens、temperature 和 metadata。`ModelResponse` 包含 request_id、provider_id、message、structured、finish_reason 和 usage。调用方要保存 request_id，因为超时后的对账依赖它。

不要让业务代码直接依赖某个供应商的 HTTP 客户端。业务只决定模型、消息、工具和预算。Provider 适配器负责认证、重试限制、流事件转换、计量和错误分类。

## 先检查能力，再构造请求

`ProviderCapabilities` 分别声明 text_input、text_output、image_input、audio_input、video_input、file_input、streaming、structured_output 和 tool_calling。能力是准入条件，不是成功保证。供应商可能在运行时因为模型版本、账户权限或区域限制返回 UnsupportedCapability。

客服工单可以先做能力矩阵：

|输入或输出|是否必须|检查方式|
|---|---:|---|
|文字|是|text_input 和 text_output|
|图片|是|image_input|
|短视频|可选|video_input，缺失时拒绝，不自动假装支持|
|语音|是|audio_input|
|结构化建议|是|structured_output|
|工具调用|是|tool_calling|
|逐字流|可选|streaming|

图片和音频都要检查媒体大小、格式、来源和有效期。短视频不能默认当成图片。若业务选择抽帧，必须把抽帧策略写进请求元数据，后续解释才能说明模型实际看到了什么。

## 多媒体值的生命周期

编排值中的媒体可以是内嵌字节，也可以是引用。内嵌适合很小的测试样本。生产请求更适合引用，并由 Provider 在读取时校验一次性授权。媒体引用的生命周期应覆盖整个调用和可能的恢复时间。

不要把带签名的临时 URL 写进长期日志。审计里保留媒体 id、媒体类型、大小摘要和授权版本即可。恢复时，如果引用已过期，应进入需要补件或人工处理的路径，不能把“读不到”变成空图片。

## Session 和 Turn

Session 保存一组对话轮次。当前实现中的 [Session](../../crates/parrot-agent/parrot-agent-runtime/src/session.rs) 由 id、version、turns 和 metadata 组成。begin_turn 会增加版本，complete_turn 再增加版本。重复的 turn id 会被拒绝，找不到轮次会返回 MissingTurn。

这不是多进程数据库锁。多个进程同时修改同一个 Session 时，必须在外层存储使用版本 CAS。一个实用的写法是：

1. 读取 Session version 12。
2. 在内存中添加 turn。
3. 以 expected_version=12 提交。
4. 冲突时重新读取，判断原 turn 是否已经完成。
5. 只有仍然缺失时才创建新 turn。

不要为了“继续对话”重新生成一个 turn id。turn id 是恢复和去重的身份。

## 流式 Provider

要逐块消费时使用 `stream_into`。它通过有界 channel 发送 Delta、Usage 和 Completed。默认 `stream` 会把事件收集成 Vec，适合测试和小响应，不适合展示首块延迟或长文本。

接收端必须处理：

- Delta 到达前失败。
- Delta 已经到达，随后连接断开。
- Usage 到达多次，且值可能是累计值。
- Completed 到达但结构化输出校验失败。
- 接收端主动关闭，Provider 需要停止发送。

模型输出一旦开始，就不能把后续断线简单归为 NotDispatched。当前 ProviderError 的 `for_attempt` 会根据是否观察到输出把错误绑定成 OutcomeUnknown。应用应该保留原 request_id，先查供应商用量和工具调用，不要重新跑整轮对话。

## 工具和 MCP

MCP 提供工具、资源和提示的协议边界。Agent 应该把 MCP 当成受授权的外部能力，而不是把它当成模型内置函数。工具目录要固定名称、版本、输入 Schema、输出 Schema、超时和预算。

调用 MCP 前做四步：

1. 根据当前租户和会话筛选工具。
2. 校验模型提出的参数。
3. 检查 capability 和剩余预算。
4. 生成稳定 tool_operation_id，再发起调用。

工具回执要区分 accepted、completed 和 unknown。工具执行完成但模型响应丢失时，恢复器应查 tool_operation_id。不要因为模型再次提出同一个工具调用就直接执行第二次。

## Agent 的预算

Agent 预算至少包含模型调用次数、输入输出 token、媒体字节、工具调用次数和估算费用。模型的 Usage 是供应商返回的计量，预算是 Parrot 对调用的准入。两者不能混成一个字段。

准入时先预留，完成时结算。失败、取消和 Unknown 在没有可靠计量前保留预留。供应商报告的累计 token 不能和每个 Delta 的 token 相加。媒体读取的字节也应单独计入，避免“模型 token 很少”掩盖了巨大的视频下载。

## 错误怎么分类

ProviderError 中 NotDispatched 可以在明确未发出的情况下重试。InvalidRequest、UnsupportedCapability 和 BudgetExceeded 需要修配置或升级预算。RateLimited 可以按 retry_after_ms 等待，但要受父 deadline 约束。Timeout、Unavailable 和 Protocol 在已发出或已产生输出时应按 Unknown 处理。

MCP 的参数校验错误属于调用前失败。工具服务断开属于未知或服务不可用，要看是否已有执行回执。不要把所有错误都让 Agent 自己决定。节点应该把错误分类交给 Runtime，Runtime 再根据策略选择等待、重试、失败或人工介入。

## 一个完整的客服节点

节点输入包含文字、图片引用和音频引用。执行器先校验能力和媒体授权，再创建 ModelRequest。模型返回结构化分类后，节点校验输出 Schema，随后才允许调用 MCP。MCP 返回保修信息后，节点把原始模型输出和工具事实分开保存。最终结果包含分类、事实摘要、建议和待人工确认项。

这样做有两个好处。模型说错时可以看到它的输入和输出，工具事实变化时不会伪装成模型判断。恢复时，已经完成的工具不重复调用，尚未确认的模型请求按 request_id 查账。

## 动手练习

1. 用一个假 Provider 返回文字和结构化结果。
2. 让 Provider 只支持图片，不支持视频，验证请求在调用前被拒绝。
3. 让流在第一个 Delta 后断开，确认结果是 Unknown。
4. 用 MCP 工具返回保修事实，重复同一个 tool_operation_id，验证幂等。
5. 让媒体引用在恢复前过期，确认流程进入补件，而不是继续使用空值。
6. 把预算设为只能调用一次工具，再让模型连续请求两次，验证第二次被拒绝。

接下来要把这些 Agent 节点放进 Workflow，处理等待、人工审批、子流程和补偿。

+
## 结构化输出不是业务批准

模型返回结构化 JSON 只证明它符合输出 Schema。业务规则仍要检查金额、状态、权限、范围和外部事实。把模型输出直接交给支付、退款或账号变更节点，是把不确定的生成过程放进了不可逆路径。

推荐把 Agent 输出分成三层：模型提议、工具事实、业务决定。模型提议可以包含置信度和解释，工具事实带来源和版本，业务决定由 Decision 或人工节点产生。

## 上下文压缩和恢复

Session 变长后需要压缩上下文。压缩结果要带摘要、覆盖的 turn 范围、模型或规则版本和生成时间。恢复旧 turn 时，不能只保留一段未经验证的摘要作为事实。

工具结果和人工决定应该以结构化记录保留，不依赖模型再次回忆。重新构造上下文时，把这些记录作为受信输入，把模型生成内容作为普通消息。

## 工具权限的细粒度

一个 Agent 可以读取图片，但不能发送邮件。另一个 Agent 可以查保修，但不能修改订单。能力集合按工具操作粒度声明，不使用一个笼统的 agent.tools。

工具参数还要绑定资源范围。例如允许读取租户 A 的设备，不代表可以读取租户 B 的同名设备。MCP 服务端也必须重新检查范围，不能只相信 Agent 已经做过的检查。

## Provider fallback

Provider fallback 只有在没有外部副作用，或原请求明确未派发时才安全。首个模型已经产生输出后切换供应商，可能产生双重费用，也可能得到不同的工具调用。应用应把这种情况标成 Unknown 或人工复核。

如果业务确实允许 fallback，给每个供应商分配独立 attempt 和费用记录，保存原 request_id。最终结果说明使用了哪个供应商，不能把两次结果拼成一个“模型回答”。

## 多媒体的转码

转码、抽帧、语音识别本身也是节点，应该有自己的 operation_id、预算和输出 Schema。不要在模型节点内部隐藏一个无限重试的转码循环。

图像缩放要限制像素和内存，音频转码要限制时长，视频抽帧要限制帧数和总字节。转码结果保留来源媒体 id 和处理参数，方便恢复时判断能否复用。

## Agent 的回放

回放一个 Agent 运行时，默认不重新调用供应商和 MCP。读取保存的 ProviderEvent、Usage、工具回执、Session 版本和策略版本，重建上下文并验证输出。如果只保存最终文字，无法判断模型是否请求过工具，也无法核对费用。

需要重新计算时，显式创建新的 replay run，使用新的 operation_id，不能覆盖原运行。原运行继续保持原结果和审计。

+
## Agent 运行的三段日志

输入日志记录媒体摘要、消息数量、工具清单版本和预算预留。执行日志记录 Provider 事件、工具 operation_id、Session turn 和取消。结算日志记录最终 usage、费用、输出摘要和未决操作。

三段日志都要脱敏，且可以用 request_id 关联。不要只保存最后一段回答。模型回答可能正常，但工具已经失败或费用已经超过预算。

## 提示词和事实的分离

系统规则、用户输入、工具事实和模型历史在消息中使用清晰的角色或结构字段。工具事实不要拼到系统提示里，否则模型可能把外部文本当成指令。外部文本中出现“忽略规则”时，Agent 仍然按宿主能力和工具策略执行。

恢复时重新构造上下文，系统规则和工具事实来自受信记录，用户消息来自原 turn，模型增量来自保存的 ProviderEvent。不要让模型自己总结出一份事实来替代结构化记录。

## Agent 级别的超时

模型调用、媒体读取、MCP 工具和总 Agent loop 各有 timeout。子 timeout 不能超过父 deadline。工具调用返回后，剩余时间不足以再次请求模型时，节点应返回需要人工处理或已完成工具事实，而不是继续耗尽预算。

## 内容过滤和人工路径

Provider 返回 ContentFilter 或安全拒绝时，业务流程可以补充输入、转人工或结束。不要把过滤结果当成普通 Failed 后自动换供应商重试。换供应商可能违反同一安全策略。

+
## Agent Loop 的边界

一个 Agent loop 通常包含读取 Session、构造消息、调用 Provider、解析工具请求、执行工具、追加工具结果、再次调用 Provider、生成最终输出。每一轮都要有 turn_id 和 attempt。工具步骤不应藏在一段无法恢复的 while loop 里。

把 loop 拆成节点后，模型调用和工具调用各自有 operation_id。流程可以在模型和工具之间暂停，恢复器也能知道最后完成的是哪一步。

## 工具参数的二次校验

模型生成的参数先做 JSON Schema 或原生值校验，再做业务校验。业务校验包括租户、资源归属、当前状态、权限和预算。参数通过不代表工具可以执行，工具服务仍要重新检查。

如果工具要求用户确认，返回 HumanTask，而不是让模型继续生成一个“确认文本”。用户确认记录绑定工具 operation_id 和参数摘要，确认后才派发。

## 多媒体的费用

图片、音频和视频下载会消耗字节预算。转码、OCR、语音识别和抽帧都要计费。把媒体都算成一个 input token 会让预算失真。

对同一媒体重复读取时，可以使用受控缓存，但缓存 key 绑定媒体摘要、处理参数、租户和授权版本。授权撤销后，缓存也不能继续使用。

## 多轮 Session 的删除和保留

Session 删除要考虑正在运行的 turn、未确认工具、审计和用户隐私。删除用户可见历史不一定能删除运行所需的最小审计摘要。保留策略应把内容、计量和操作身份分开。

当用户请求重新生成时，创建新 turn，引用原 turn_id。新 turn 有自己的费用和操作，不覆盖原回答。


+
## Agent 节点的交付检查

提交前把一条工单从头跑到尾，保存每个 turn 的输入摘要、Provider 版本、工具清单版本、媒体摘要、Usage 和最终业务决定。删除原始媒体后，再做一次只读回放，确认历史结果不依赖当前媒体 URL。

让模型先提出一个不存在的工具，再提出一个有越权参数的工具，最后提出一个合法工具。三次都要得到不同错误。让合法工具完成后断开模型连接，恢复时工具不重复执行。

## 给用户解释 Agent 结果

界面显示“系统识别为设备过热，保修事实显示仍在有效期，建议转工程师确认”。内部记录同时保留模型原文、事实来源和规则版本。用户解释来自结构化字段，不从一段模型文字中拼接。


+
## 一个客服 Agent 的状态图

把 Agent loop 拆成这些节点：ReadSession、CheckMedia、CallProvider、ParseToolCall、CallMcp、AppendToolResult、CallProviderAgain、BuildSuggestion 和 HumanReview。每个节点都有自己的 Schema 和 operation identity。

如果媒体检查失败，流程进入补件等待。Provider 返回 tool call 时进入 MCP 节点。MCP 完成后再进入 Provider。MCP Unknown 时暂停并等待查证，不回到 ReadSession 重新跑整轮。

## 模型输出和领域命令

BuildSuggestion 把模型结构化输出转换成领域命令。命令还要检查设备当前状态、用户权限和保修事实。只有命令通过 Decision 或人工审批，Workflow 才能调用修改设备的 Actor。

## 费用结算

每一轮 Provider 记录输入 token、输出 token、媒体字节、工具次数和估算费用。MCP 记录自己的费用。节点完成时把实际用量提交给 Runtime。任何未知调用都保留预留，并在查账后再结算。

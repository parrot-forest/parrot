# Scheme v2：让原生值穿过编排边界

这篇说明 Scheme 如何作为 Parrot 编排的宿主语言或节点实现。目标是保持 Scheme 的原生值语义，同时让 Runtime 看到统一的请求身份、预算、能力、截止时间和恢复结果。JSON 可以作为显式投影，但不能冒充 canonical Datum。

## 三层各自做什么

`parrot_scheme::Datum` 是 Scheme 的原生值。它保留符号、列表、精确数和宿主引用等语义。Scheme API 负责编排专属的 VM-neutral ABI。Scheme adapter 负责把 Runtime 节点、继续执行和事件订阅接到真实的 Scheme VM。

这三层不能合并。若在 orchestration API 再定义一套 Datum、HostReference 或 capability registry，久而久之会出现两套值系统。一个值在 Rust 里看起来正确，进入 Scheme 后却丢了符号或精度，问题会一直拖到恢复阶段才暴露。

## v2 Wire 的头和载荷

当前协议版本是 2，编码名是 `parrot-sexpr-1.0+datum`。帧由协议版本、SchemeHeader、payload_digest 和 payload 组成。Header 包含 encoding、request_id、message_type、application_id、tenant_id、run_id、node_id、flow_version、trace、deadline、capabilities 和 budget。

[wire.rs](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs) 定义了：

- `SCHEME_PROTOCOL_VERSION = 2`
- `MAX_HEADER = 64 * 1024`
- `MAX_PAYLOAD = (1 << 20) - 28`
- 消息类型包括 Invoke、Run、Cancel、Observe、Event、Pause、Resume、Resolve、Reply 和 OutcomeUnknown。

解码时要传入 expected_flow。帧里的 flow_version 不匹配时拒绝。payload_digest 只能检查损坏，不能证明调用方有权限。权限、能力、租户和预算必须由已认证的宿主策略再次核对。

## 发送一个 Scheme 节点请求

节点请求至少要有 request_id、run_id、node_id、flow_version、tenant_id、deadline 和 budget。payload 里放 canonical Datum 的编码。不要把运行号拼在普通字符串里再让接收方解析，身份字段应来自 Header。

推荐的发送顺序：

1. Runtime 生成请求身份。
2. 宿主检查能力和剩余预算。
3. adapter 把 Rust 输入投影成 Datum。
4. wire 层编码并限制帧大小。
5. Scheme VM 运行过程。
6. 返回 Reply、Waiting 或 OutcomeUnknown。
7. Runtime 以原操作号提交结果。

如果过程执行了外部写入，回调丢失时应返回 OutcomeUnknown，并保留 PendingToken 或等价的恢复记录。不要让 VM 重启自动重新执行整个过程。

## canonical Datum 与 JSON

JSON 适合日志、HTTP 消费者和简单配置。它不能表达所有 Scheme 值。符号、精确整数、字节、宿主引用和某些列表结构都需要类型信息。

显式 projection 应该说明：

- 原始 Datum 的类型。
- JSON 对应的值。
- 无法无损表达时的拒绝原因。
- 是否可以在恢复时从 JSON 还原。
- 投影是否用于业务数据还是仅用于观察。

业务结果如果要保存，最好保存 canonical Datum 的摘要和版本，再按需保存一个人类可读投影。不要把 JSON 字符串当成 authoritative value。

## PendingToken 和继续执行

一个 Scheme 过程等待外部结果时，VM 可以返回 PendingToken。Token 是继续执行的身份，不是 VM 指针，也不是权限凭证。宿主需要把 token 绑定到 application、tenant、run、node、operation、flow_version、capability generation 和 deadline。

恢复时：

1. 从 continuation store 读取 token。
2. 核对流程版本和节点身份。
3. 核对 capability 是否仍然有效。
4. 查外部操作回执。
5. 生成 Resume 或 OutcomeUnknown。
6. 将结果交回 resident runtime。

token 过期、租户撤权、运行被取消或流程版本不匹配时，拒绝继续。不能因为 token 的字节格式正确就恢复。

## resident runtime 与 restartable runtime

Resident runtime 长期保留 VM template、共享过程和宿主注册。适合高频调用，避免每个请求重新创建 VM。Restartable runtime 把可恢复状态存进 continuation store，进程退出后从持久记录重新建立 VM。

Resident 不等于永不重启。它仍然要处理 VM 代次、模板版本、能力撤销和 pending token。Restartable 不等于每次都创建新线程。线程和 Tokio runtime 应由宿主生命周期管理，不要为每个 Scheme 调用建立操作系统线程。

## SchemeGraphHost

SchemeGraphHost 负责把 Scheme 中的图定义交给编排 Runtime。它应只接受受信的 graph template 或经过 Schema 校验的定义。脚本可以提供业务节点逻辑，但不能自行修改宿主的 capability policy、预算上限或租户身份。

创建图时检查节点 id、kind、版本、输入输出 Schema 和执行 profile。执行图时检查 flow_version 与部署版本。读取事件和检查点时，只能使用宿主授权的 namespace。错误应映射为 Scheme 可理解的错误值，同时保留 Rust 侧的结构化错误。

## 取消和观察

Cancel 是一个新的带身份消息。它要绑定原 request_id、run_id、node_id 和 operation_id。发送 Cancel 只表示取消请求已提交，不能证明外部写操作已撤回。

Observe 用于读取运行、事件或流进度。观察接口不应触发业务动作。对于 Unknown，Observe 应显示原操作身份、最近回执、最后检查点和下一步恢复建议，而不是自动执行 Resolve。

## 安全边界

Scheme 代码不应该直接访问文件路径、网络 socket、数据库连接或 Actor 引用。所有外部能力通过宿主注册的 capability 暴露。宿主对每次调用重新检查租户、预算、deadline 和能力代次。

错误消息可以返回 code、message 和 safe_details。不要把密钥、完整媒体 URL、原始认证头或内部堆栈放进 Scheme 错误值。需要排障时，用 trace_id 关联受保护的服务器日志。

## 动手练习

1. 发送一个带文本、符号和精确整数的 Datum，确认往返后类型不变。
2. 构造一个超过 MAX_PAYLOAD 的帧，确认在进入 VM 前拒绝。
3. 用错误 flow_version 解码，确认得到 FlowVersion 错误。
4. 返回 PendingToken 后重启宿主，按 token 恢复。
5. 在等待期间撤销 capability，确认 Resume 被拒绝。
6. 让外部写操作完成但回包丢失，观察 Scheme 收到 OutcomeUnknown。
7. 用 JSON projection 展示结果，并确认 canonical Datum 仍然是恢复依据。

+
## Frame 解码顺序

收到 Scheme frame 后先做长度检查，再解析固定前缀和 header。检查 protocol_version、encoding、payload_digest、身份字段、flow_version、budget 和 deadline。所有检查通过后才把 payload 交给 Datum 解码或 VM。

payload digest 发现传输损坏，但不能证明消息来自可信调用方。认证、权限和 capability 校验在宿主进行。不要为了方便把整个 header 交给 Scheme 代码，让脚本决定自己属于哪个租户。

## Datum 的往返测试

准备以下值：

- 文本 hello。
- 符号 status。
- 精确整数。
- 字节串。
- 嵌套列表和 Map。
- 带 HostReference 的调用参数。
- Null 和布尔值。

每个值编码、解码、比较类型和内容。再做 JSON projection，确认不能表达的值被拒绝或显式标注。不要只比较打印出来的字符串，因为符号和字符串可能打印得很像。

## HostReference

HostReference 是宿主持有的能力引用，不是把 Rust 指针暴露给 Scheme。引用要有类型、权限、租户范围和生命周期。跨进程或重启后不能直接恢复内存地址。

需要恢复时保存引用的逻辑标识和版本，再由宿主重新解析。解析失败时返回能力或资源错误，不能返回一个空引用继续执行。

## PendingToken 的生命周期

创建 token 时写入 continuation store。token 记录等待原因、原 operation_id、flow version、node_id、deadline、capability generation 和 VM template version。Resume 成功后标记 token 已消费，重复 Resume 返回幂等结果或冲突。

token 过期要能清理，但清理前确认对应运行不是 Unknown 或人工等待。删除 token 不应删除外部操作记录。外部操作仍然可能晚到。

## resident runtime 的线程管理

resident runtime 由宿主创建一个共享 Tokio runtime 和 VM pool。每个请求借用 VM template，使用自己的调用上下文和 budget。不要为每个请求创建 OS thread。关闭时先停止新调用，等待已有调用和 pending token 进入可恢复状态。

VM template 升级时保留代次。旧运行的 continuation 由旧 template 恢复，或通过明确 migration 转换。不能把新 template 当成旧 VM 的二进制兼容替代。

## 观察 Scheme 运行

Observe 返回状态、最近事件、pending token 摘要、预算和 capability generation。它不执行过程，不推进节点，不触发外部调用。调试接口要限制租户和应用范围，避免通过错误响应泄露其他运行是否存在。

## 外部消费者

需要给 Scheme 使用者提供一个最小 consumer crate。它只依赖公开 Scheme API 和实际 adapter，使用 Cargo.lock 固定版本。consumer 测试 wire round-trip、错误帧、取消、等待、恢复和能力撤权。这样版本升级能及时发现 ABI 变化。

+
## 消息类型的实际用途

Invoke 用于调用一个宿主过程，Run 用于启动流程，Cancel 用于控制已有操作，Observe 用于只读查看，Event 用于事件通知，Pause 和 Resume 用于等待控制，Resolve 用于提交未知结果的查证，Reply 返回结果，OutcomeUnknown 表示结果尚未确认。

消息类型不能只靠 payload 推断。Header 中的 message_type 参与权限检查和路由。比如 Observe 不能触发 Invoke，Resolve 不能在没有原 operation_id 时创建新业务动作。

## 大帧和媒体

Scheme frame 只承载受限 payload。大型媒体使用 MediaReference，通过宿主能力读取。读取媒体时重新检查租户、过期时间、大小和媒体类型。不要把大文件分割成一堆没有顺序和摘要的 Datum。

分片媒体需要 segment id、sequence、digest 和完成标记。恢复时缺少一片就停在等待或 Unknown，不把不完整文件交给模型或业务节点。

## VM 生命周期

启动 resident runtime 时注册能力、模板和受信过程。关闭时停止新消息，等待运行中的过程返回或持久化 PendingToken。未持久化的局部变量会随着 VM 消失，不能声称可恢复。

restartable runtime 需要在每个可能等待的位置写 continuation。同步纯计算可以不写 token，但只要调用外部服务或等待事件，就必须有恢复身份。

## Scheme 错误映射

WireError 说明帧或协议问题，SchemeAdapterError 说明适配器和 VM 问题，NodeError 说明编排节点问题。映射到 Scheme 时保留分类和安全消息，Rust 侧保留原始 source。恢复器根据分类决定拒绝、等待或查证。

+
## canonical Datum 的测试向量

维护一组版本固定的 wire vectors，包含 header、payload、digest、期望解码值和错误。每次协议或编码器修改都跑向量。向量不包含真实密钥、用户媒体或个人路径。

跨平台用同一向量在 macOS、Linux 和 Windows 解码。结构化值比较类型和内容，不比较内存地址或 VM 内部对象。

## 能力代次

宿主撤销能力时提升 capability generation。PendingToken 保存创建时的 generation。恢复时必须比较当前 generation，旧 token 不能使用已经撤销的能力。

能力新增也不自动授予旧 token。只有宿主明确允许，才能把新能力加入 continuation 的授权集合。

## 外部调用和 Scheme

Scheme 过程调用 Actor、Provider 或 MCP 时，宿主生成 operation_id 并把它传给 adapter。Scheme 代码不能自行生成一个看似相同的操作号覆盖宿主身份。

过程返回 Unknown 后，观察和恢复入口使用相同 operation_id。新 VM 只负责读取回执，不重新执行过程。

## 版本共存

resident runtime 可以同时保留多个 template version。新请求选择新版本，旧 PendingToken 选择旧版本。模板退休前扫描是否仍有 continuation 引用它。


+
## Scheme 集成验收顺序

先验证不经过 VM 的 frame encode/decode。再验证 Datum projection。再验证同步 Procedure。再验证 PendingToken。最后验证 Actor、Provider 和 MCP 的跨边界调用。

每一步都跑错误场景。frame 大小超限、flow version 错误、租户不匹配、能力撤销、token 过期、VM template 不匹配和外部操作 Unknown。不要在 VM 已经运行后才发现帧身份没有校验。

## Scheme 调试记录

记录 request_id、run_id、node_id、flow version、VM template version、token 状态、operation_id 和错误分类。不要记录完整 Datum、原始媒体或宿主引用。调试工具只读，不能把 Observe 变成 Resolve。

## Scheme 和 JSON 的边界

JSON projection 用于 UI、HTTP 和简单日志。恢复、精确数、符号、宿主引用和 PendingToken 继续使用 canonical Datum 或宿主记录。任何 JSON 投影都带 projection version，防止后续字段变化时误还原。

+
## Scheme 调用维修流程

Scheme 入口创建 Datum，包含设备符号、申请 Map 和媒体引用。宿主把 Datum 投影成 Flow input，保存 canonical digest。节点返回时重新投影成 Datum，保持符号和精确数。

流程调用 Provider 时，Scheme 只能看见受宿主授权的过程名称。Provider 的 operation_id 由 Rust adapter 生成，Scheme 不能替换。等待外部回执时返回 PendingToken，宿主保存 continuation record。

## 重启场景

进程退出后新宿主读取 continuation。它检查 token、run、node、flow version、template version、capability generation 和 deadline。全部匹配才 Resume。任何不匹配都保留 token 和操作记录，返回需要人工处理的错误。

## 线协议升级

协议新增消息类型时，旧宿主对未知类型返回明确 WireError。不要把未知类型降级成 Invoke。协议版本升级时保留旧解码路径，直到所有旧 continuation 结束。

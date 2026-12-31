# 跨语言接入与诊断

固定对端协议方向、type key、编码、帧长、超时和错误映射。先用同一组固定样本核对编解码，再启动两个独立进程。跨语言联通与宿主生命周期需要分别验收。

| 入口 | 首次接入 | 需要单独验证 |
|---|---|---|
| JVM 与 Akka | 对照共享向量实现请求和回复，按需接网关 | JVM 制品版本、Actor 退出与重连后的路径 |
| [Python 与 Ray](../../interop/python/README.md) | 固定 Python 环境，先运行协议示例，再绑定任务执行器 | 资源调度、进程回收、媒体引用与断线 |
| Erlang | 按支持方向协商连接和消息类型 | 进程重启、超时与对端能力变化 |
| C++ Lite | 以轻量契约和 TLS 桥为界 | 对象寿命、错误返回、缓冲和资源释放 |
| TypeScript Lite | 对照支持的帧、整数和二进制表示 | 大整数精度、长度边界和不支持操作 |
| [Scheme](scheme.md) | 区分原生 Datum、网络 Wire 与编排 v2 封套 | 编码、能力、令牌、宿主换代 |

## 最小互通实验

从字符串、空列表、二进制和非 ASCII 键开始。用正常上限与超限各发一次，验证错误可解析。再让接收方在提交后断连，证明原操作号仍可查询。若对端缺少需要的取消或恢复能力，应在派发业务前拒绝。

## 排障顺序

先看连接和节点身份，再查协议协商和服务路径，最后看接纳、处理和回复事件。按 trace、run、step 和操作号关联，避免记录完整媒体、授权内容和私密文本。用 [观测接口](observability.md) 与 [真实案例](../cases/websearch/05-wire-and-protocol.md) 复核端到端路径。

## 跨语言的最小合同

跨语言通信至少固定编码、协议版本、身份字段、错误类别、长度限制和 capability 语义。Rust trait 不会自动成为 Python、JVM、C++、BEAM 或 Wasm API，必须建立独立 consumer 测试。

## 数据投影

OrchestrationValue、ProviderEvent、DecisionResult 和 Scheme Datum 投影到 JSON 或其他语言时，保留类型、版本和摘要。不能把 Unknown、精确数、媒体引用或宿主引用压成普通字符串。

## 诊断

跨语言错误记录 request_id、operation_id、协议版本和目标语言。收到未知消息时拒绝并保留原始摘要，不猜测默认字段。兼容转换放在边界 adapter。

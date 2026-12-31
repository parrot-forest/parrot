# 组件地图与职责边界

本页把仓库中的 crate 按职责重新归类。判断依据是当前源码和 Cargo 依赖，而不是目录名称或历史设计稿。当前手册生成基线为 `11a61d6d503182e93bcb371f7540e1c6e7752dbf`。修改源码后，应重新生成 API 库存并重新运行文档检查。

## 分层地图

| 层 | 主要 crate | 负责的事情 | 明确不负责 |
|---|---|---|---|
| Actor 基础设施 | `parrot-api`、`parrot`、`parrot-config`、`parrot-remote`、`parrot-node` | 消息、邮箱、监督、生命周期、远程传输、目录、分片、写权和节点容量 | 图执行、模型供应商、MCP、Workflow 语义、Scheme VM |
| 编排契约 | `parrot-orchestration-core` | 值、媒体、Schema、图、事件、能力、预算、重试和 Unknown outcome | Actor、数据库、Provider、MCP、Scheme VM |
| 编排运行时 | `parrot-orchestration-runtime`、`parrot-orchestration-durable` | 节点调度、并发 Join、检查点、事件、Timer、Outbox 和恢复接口 | 业务规则、供应商协议、Actor mailbox |
| 平级应用 | `parrot-workflow-*`、`parrot-decision-*`、`parrot-agent-*`、`parrot-fsm-*` | 各自的节点、状态、策略、会话、工具、规则和状态转移 | 互相拥有对方的业务状态 |
| 适配器 | `parrot-orchestration-parrot-adapter`、`...agent-adapter`、`...fsm-adapter`、`...scheme-adapter` | 把外部运行时映射到 Core/Runtime 契约 | 扩展 Core 的第二套值、预算或生命周期模型 |
| Scheme 互操作 | `interop/scheme`、`interop/fsm-scheme`、`parrot-scheme-rust` | 原生 Datum、宿主能力、常驻 VM、Scheme 配置和 FSM Scheme 绑定 | 编排专属图语义或 JSON 假 Datum |

依赖方向固定为：

```text
parrot-api -> parrot -> parrot-remote / parrot-node
                         ^
orchestration-core -> orchestration-runtime -> adapters -> applications
                                               ^
                         interop/scheme <------ scheme-adapter
```

普通 Actor 应用只需要 Actor 基础设施。只有应用明确需要图执行、持久等待、模型工具或 Scheme 节点时，才引入对应层。适配器可以使用共享 Actor Runtime，也可以装配专用 Runtime。共享实例只共享基础资源，应用只能取消和回收自己的工作。

## 一次调用的责任分界

1. 应用门面完成身份、租户和输入校验，并生成 `operation_id`。
2. Actor 或编排运行时检查期限、预算、能力和版本。
3. Core 只处理可序列化的中立值。大对象通过 `MediaReference` 传递，读取时再次检查租户、大小、版本和有效期。
4. 适配器执行外部调用并把完成、拒绝、取消和 Unknown 映射为统一结果。
5. Runtime 用 CAS 提交检查点和事件，外部通知由 Outbox 发送。
6. 业务侧根据操作回执确认外部效果。传输成功不能直接等同于业务动作成功。

## 状态和数据的拥有者

| 数据 | 拥有者 | 允许的读写方式 |
|---|---|---|
| Actor mailbox 和监督状态 | Actor Runtime | 通过 Actor API 和生命周期回执 |
| 分片布局、代次和写权票据 | `parrot-node`/Directory | 通过版本化布局和 CAS，禁止业务直接改表 |
| 图定义、节点输出和运行事件 | Orchestration Runtime | 通过 Core 类型、事件和检查点存储 trait |
| 规则、事实快照和解释记录 | Decision | 通过 Decision API，不能从 Workflow 私自修改 |
| FSM 当前状态和转移版本 | FSM | 通过 FSM command、snapshot 和 adapter |
| Provider 用量、MCP 会话和 Agent journal | Agent | 通过 Provider/MCP/Agent trait，未知费用先冻结 |
| Scheme 原生值和宿主能力 | `parrot_scheme` | 通过 `Datum`、`HostReference`、`CapabilityRegistry` 和 `PendingToken` |

## 部署形态

### Local

单进程、内存节点或本地 Actor。适合开发和纯函数图。没有远程路由、故障接管或断电恢复承诺。

### Connected

启用 Remote、Directory、mTLS 和分片路由。适合跨进程调用。必须记录路由版本、调用域、尝试号和 Unknown 查询入口。

### Durable

在 Connected 之上注入 Durable Store、Inbox、Outbox、Timer 和检查点。只有在后端通过 fsync、租约、CAS、恢复和对账测试后，才能把“已确认”解释为可恢复接收。

### Application-composed

Workflow、Decision、Agent 或 FSM 作为平级应用运行。每个应用拥有自己的策略和状态，但可以共享一个已经通过基础设施门禁的 Actor Runtime。

## 扩展规则

- 新应用先依赖 Core，再选择 Runtime 和适配器。
- 新的外部系统写 adapter，不把外部字段塞进 Core。
- 新的配置来源必须收敛到同一 Rust policy 类型和同一校验错误。
- 新的持久后端实现公共 trait，不暴露 SQL 表布局、文件锁和私有 journal。
- 新的 Scheme 功能复用原生 `Datum` 和宿主能力，不复制 VM、continuation 或 capability registry。
- 任何能产生外部不可逆效果的节点都必须带 `operation_id`、幂等键、期限和 Unknown 处理。

## 变更和发布

公共契约当前仍处于 `0.1.x`。新增字段和枚举分支属于兼容风险，业务应通过自己的 DTO 或 facade 隔离。发布前固定源码提交、Cargo.lock、feature、目标平台、协议向量和恢复样本，分别运行单元、集成、故障注入、跨进程、跨语言和长稳验证。文档中的“稳定入口”表示兼容导向的使用路径，不表示所有部署形态已经发布或完成生产验收。

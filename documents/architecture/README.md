# 架构总览

从一个有状态的计数器出发。单机版让 Actor 串行修改状态，跨机版增加路由和写权；只有在需要让多个步骤共同等待、恢复时，才让编排运行时参与。

<!-- layers -->

## 三条运行路径

| 路径 | 创建者负责 | 运行时负责 | 保留在业务侧 |
|---|---|---|---|
| 本地 Actor | 选择 Thread、Actix 或门面，注册协议与监督关系 | 邮箱、生命周期、等待与退出通知 | 消息类型、状态转换、幂等要求 |
| 分布式 Actor | 安装 Node、Remote、Directory 和可选写入围栏 | 连接、寻址、分片宿主、所有权检查 | 稳定资源键、事务、外部效果凭证 |
| 编排 | 定义图和 Schema，注册执行器与持久化实现 | 准入、预算、转换、暂停与恢复 | 授权策略、补偿规则、未知结果裁定 |

`parrot-api` 提供协议，`parrot-actor` 提供引擎。`parrot-config` 依赖协议，上层将配置解析为引擎和远程选项。普通 Actor 无需加载模型、图、数据库或 Scheme VM。多语言系统通过 Wire、宿主或 ABI 接入，各自声明支持范围。

## 编排的依赖方向

`parrot-orchestration-runtime` 依赖 `core` 的中立契约。应用先选择内存执行器，只有处理 Actor 节点时才装配 `parrot-adapter`。Workflow、Decision 和 Agent 拥有各自定义与状态。FSM 可以独立部署，也能向 Decision 提供历史相关转移。

共享 Actor Runtime 的使用者只释放自己的任务，创建专用实例的应用负责排空与关闭。存储由宿主注入。把编排持久化库放进 Actor 底层会让普通应用无条件承担上层依赖。

## 进一步阅读

- [请求如何执行](execution.md) 覆盖入口、排队、执行、回执和关闭。
- [故障与恢复](recovery.md) 说明分片、写权和持久执行。
- [扩展与部署](extensions.md) 说明组件、互操作和新应用如何接入。
- [部署拓扑与容量](deployment.md) 说明 Local、Connected 和 Durable 的选择以及共享运行时边界。
- [分层边界](boundaries.md) 说明 Core、Runtime、应用和适配器的依赖方向。
- [现行架构决策](../../docs/PARROT_PLATFORM_DECISIONS.md) · [分层检查脚本](../../tools/orchestration_layer_dependencies.sh) · [工作区清单](../../Cargo.toml)。

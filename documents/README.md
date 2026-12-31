# Parrot 开发者手册

一个本地计数器只需要 Actor。要让请求跨节点、让流程在重启后继续，或让模型调用工具，再按需要添加对应的组件。

[打开离线手册](index.html) · [架构设计](architecture/README.md) · [API 使用指南](api/README.md) · [WebSearch 案例](cases/websearch/README.md)

## 从任务选择入口

| 我想做什么 | 先读 | 验证结果 |
|---|---|---|
| 启动第一个 Actor | [方法、消息与引用](api/actor.md) | 顺序读出 2、5，退出时关闭宿主 |
| 将本地服务放到集群 | [远程调用](api/remote.md) · [分片与写权](api/sharding.md) | 能区分拒绝、已确认、结果未知 |
| 让纯函数在图中执行 | [Core 与 Runtime](api/graph.md) | 输入去掉前后空格，不启动 Actor |
| 实现审批、规则或状态转移 | [Workflow](api/workflow.md) · [Decision](api/decision.md) · [FSM](api/fsm.md) | 等待可恢复，决策可解释，状态可重放 |
| 接入模型或脚本 | [Agent 与 MCP](api/agent.md) · [Scheme](api/scheme.md) | 工具调用可追溯，越权调用被拒绝 |
| 从真实应用理解部署 | [WebSearch 十章](cases/websearch/README.md) | 用仓内语料验证抓取、检索和重启 |

## 编排专题

初次开发从第十二篇开始。评审系统先读第十一篇。已有业务准备升级时，先看第九篇和第十六篇。各篇先讲当前用法和源码定位，随后收录标明来源的仓内设计、操作或历史验收资料。设计草图与历史批次不代表当前发布承诺。

| 章节 | 解决的问题 |
|---|---|
| [01 Core 与 Runtime 分层](orchestration/01-core-runtime.md) | 从轻量节点到并行汇合，检查输入、预算和取消 |
| [02 Durable 与未知结果恢复](orchestration/02-durable-recovery.md) | 用两个写者验证版本冲突、令牌与恢复 |
| [03 Actor 调用、回执与取消](orchestration/03-actor-delivery.md) | 按确认条件选择调用方式，处理迟到回复和缺帧 |
| [04 Agent、媒体与 MCP](orchestration/04-agent-tools.md) | 实现公司网关和原生客户端，核对会话与费用 |
| [05 Workflow 六类节点](orchestration/05-workflow-nodes.md) | 连接审批、子流程、事件、定时和补偿存储 |
| [06 Decision 规则与审计](orchestration/06-decision-rules.md) | 复现规则顺序、外部事实、时序和审计 |
| [07 独立 FSM 与决策适配](orchestration/07-fsm-decision.md) | 分清状态写入、分布计算与抽样 |
| [08 Scheme v2 与常驻运行时](orchestration/08-scheme-wire.md) | 核对原生值、线协议、异步继续与撤权 |
| [09 API 稳定性与应用迁移](orchestration/09-migration.md) | 判断应用要改什么，如何带着旧数据升级 |
| [10 测试设计与发布验收](orchestration/10-qualification.md) | 设计从单元到跨平台长稳的验证矩阵 |
| [11 编排平台架构设计](orchestration/11-platform-design.md) | 评审组件、部署、资源隔离和可观测性 |
| [12 编排开发者手册](orchestration/12-developer.md) | 从能运行的图出发，逐步接入外部节点 |
| [13 编排 API 使用指南](orchestration/13-public-api.md) | 按库查字段、枚举、方法签名及错误 |
| [14 测试与运维手册](orchestration/14-operations.md) | 按现象排障，检查追踪和接管证据 |
| [15 跨组件场景手册](orchestration/15-scenarios.md) | 从一笔维修申请走到多租户灰度 |
| [16 代码一致性审计](orchestration/16-audit.md) | 查看源码裁定及历史评审的适用范围 |

## 阅读基线

本手册的 API 库存由 `documents/tools/inventory.mjs` 从当前提交的 rustdoc JSON 生成。页面会显示库存提交和包版本，不能把旧的生成物当作当前源码承诺。稳定性建议按使用场景分级，详见 [API 分级](api/README.md)。HTML 版支持从本地文件打开，源码链接使用仓库相对位置。主仓的 `docs` 子模块包含设计与验收资料，`documents` 保存开发者手册。构建和更新方式见[维护说明](tools/README.md)。

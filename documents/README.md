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

## 阅读基线

本手册的 API 库存由 `documents/tools/inventory.mjs` 从当前提交的 rustdoc JSON 生成。页面会显示库存提交和包版本，不能把旧的生成物当作当前源码承诺。稳定性建议按使用场景分级，详见 [API 分级](api/README.md)。HTML 版支持从本地文件打开，源码链接使用仓库相对位置。主仓的 `docs` 子模块包含设计与验收资料，`documents` 保存开发者手册。构建和更新方式见[维护说明](tools/README.md)。

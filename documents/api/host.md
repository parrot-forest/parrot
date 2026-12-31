# 配置、装配与插件

**锁版可用** 的配置和清单解析适合放在服务启动阶段。动态加载和多节点部署按目标平台验收。

## 读取运行参数

```rust
use parrot_config::ParrotConfig;
let settings = ParrotConfig::builder()
    .load_default_locations()?
    .thread_shared_pool_size(8)
    .build()?;
```

显式覆盖优先于文件，未配置的项才使用默认值。`PARROT_CONFIG` 明确指定的文件缺失时停止启动。默认位置没有文件时可以沿用默认配置。先处理 `ConfigError`，再将解析结果交给对应引擎。不要把分片策略的 Scheme 输入误用于整个 TOML 配置文件。

## 从清单生成部署计划

```rust
use parrot_app::{AppManifest, plan_with_limits};
let app = AppManifest::from_file_with_limits(path, &limits)?;
app.validate_or_err()?;
let plan = plan_with_limits(&app, topology, &limits)?;
```

这里 `path` 是 `&Path`，`topology` 实现 `TopologyView`，`limits` 是 `ApplicationLimits`。解析、校验、规划、运行是四个步骤。使用 `app.component(name)` 查找组件。先校验依赖、接线和目标，再交宿主创建。规划成功不会启动进程。部分启动失败时按实际已创建实例反向清理。

## 插件边界

| 类型 | 所需包和开关 | 验收 |
|---|---|---|
| 原生服务 | parrot-app 的 host | [native_services](../../crates/parrot-app/examples/native_services.rs) 核对绑定与销毁 |
| 动态库 | parrot-abi、dylib | [dylib_manifest](../../crates/parrot-app/examples/dylib_manifest.rs) 验证 ABI 版本、制品信任、排空后卸载 |
| Wasm | parrot-wasm 的 runtime、宿主 wasm | [wasm_manifest](../../crates/parrot-app/examples/wasm_manifest.rs) 检查导入、资源限额、异常恢复与句柄释放 |
| Scheme | 宿主 scheme | 注册原生能力和可调用入口，逐个验证权限与超时 |

生命周期钩子失败也要完成资源释放。不要跨实例缓存原生指针或 Wasm 句柄。用 [record_replay](../../crates/parrot-app/examples/record_replay.rs) 验证录制与回放，外部副作用必须在回放边界隔离。

## 组合根是唯一装配位置

配置加载、Schema 注册、NodeRegistry、Runtime、Durable、Actor、Provider、MCP 和 Scheme host 都在组合根创建。业务节点收到的是已经绑定的客户端，不应在 execute 中读配置文件或创建线程池。

## 配置分层

静态部署配置包含版本、后端、资源上限和能力策略。租户配置包含路由、预算和工具许可。运行请求只能缩小能力和预算，不能提高部署上限。配置变更需要版本和审计。

## 插件边界

插件提供明确 trait 和版本，不直接读宿主内部状态。加载失败在启动阶段暴露，不能等第一笔业务请求才发现。插件关闭时要停止新任务并释放自己的资源。

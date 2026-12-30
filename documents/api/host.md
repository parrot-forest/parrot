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

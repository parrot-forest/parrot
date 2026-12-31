# 离线手册维护

在仓库根目录执行 `npm ci --prefix documents/tools --ignore-scripts`。编辑对应 Markdown 后运行 `npm run build --prefix documents/tools`，提交生成的 index.html 和源文件。浏览器只加载本地文件，导航、目录和搜索不需要 Node 服务。`npm test --prefix documents/tools` 使用本机 Chrome 验证页面。图标来自 [Lucide](https://lucide.dev/)，见 [许可](LUCIDE-LICENSE)。

运行 `npm run test:api --prefix documents/tools` 校验库存绑定的提交、源码文件和行号范围，并在 Chrome 里检查各级代表 API 的完整路径、风险标签和源码链接。源码变动后先按下方步骤重建库存。该命令与 `npm test --prefix documents/tools` 分别检查接口分级和页面交互。

## 刷新公开路径

选择源码干净、带锁文件的工作树，使用 Rust 1.98.1 和专用目标目录。下列命令只在生成 rustdoc JSON 时开启不稳定输出。脚本核对 schema 60、版本与库数量。首次运行需准备 Cargo 依赖。

```sh
export CARGO_TARGET_DIR="$PWD/target/manual"
RUSTC_BOOTSTRAP=1 RUSTDOCFLAGS="-Z unstable-options --output-format json" cargo doc --locked --no-deps --lib --all-features -p parrot-actor -p parrot-api -p parrot-api-derive -p parrot-config -p parrot-remote -p parrot-cpp-tls -p parrot-app -p parrot-abi -p parrot-wasm -p parrot-node -p parrot-fsm-core -p parrot-fsm-actor -p parrot-fsm -p parrot-agent-core -p parrot-agent-provider-api -p parrot-agent-providers -p parrot-agent-runtime -p parrot-agent-durable -p parrot-agent-mcp -p parrot-agent-wire -p parrot-agent-cli -p parrot-agent -p parrot-orchestration-core -p parrot-orchestration-runtime -p parrot-orchestration-durable -p parrot-workflow-core -p parrot-workflow-runtime -p parrot-orchestration-parrot-adapter -p parrot-decision-core -p parrot-decision-runtime -p parrot-orchestration-agent-adapter -p parrot-orchestration-scheme-api -p parrot-orchestration-scheme-adapter -p parrot-orchestration-scheme-ffi -p parrot-orchestration-fsm-adapter
RUSTC_BOOTSTRAP=1 RUSTDOCFLAGS="-Z unstable-options --output-format json" cargo doc --locked --no-deps --lib --all-features --manifest-path interop/scheme/Cargo.toml
RUSTC_BOOTSTRAP=1 RUSTDOCFLAGS="-Z unstable-options --output-format json" cargo doc --locked --no-deps --lib --all-features --manifest-path interop/scheme/derive/Cargo.toml
RUSTC_BOOTSTRAP=1 RUSTDOCFLAGS="-Z unstable-options --output-format json" cargo doc --locked --no-deps --lib --all-features --manifest-path interop/fsm-scheme/Cargo.toml
node documents/tools/inventory.mjs . "$CARGO_TARGET_DIR/doc"
```

按新提交重新核对 reader.js 的分级规则和使用指南。更新基线、示例、页面元数据，检查公开路径、重导出和启动特性。签名为声明摘录，精确签名与上下文以对应版本源码为准。网页检查和 API 行为测试分别记录。

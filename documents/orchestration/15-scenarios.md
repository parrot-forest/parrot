# 跨组件场景手册

下面贯穿一张设备维修申请。申请人提交设备序号、故障照片和语音说明。系统查询保修，识别附件，计算风险，必要时请求工程师确认。先准备两名租户、同一个显示单号和不同的业务身份，使用可回读的测试账本代替真实收费服务。

## 第一轮，跑通顺序和并行

从[顺序清理](../api/graph.md)开始，将设备序号前后的空格去掉，拒绝空值。把清理结果送入两个只读分支。左边用 Actor Ask 查询设备档案，右边用 MCP 工具读取保修事实。两者都返回后使用全部汇合。先固定响应次序，再交换两侧速度。两个结果都叫 status 时，给它们独立的字段，避免一个分支覆盖另一个。

让保修工具变慢，左边已经完成。暂停并恢复，检查左边不会重复发起查询。再让右边返回事实未知，观察决策转人工。需要验证部分成功策略时，改成两个等价的只读档案源。保修证明和设备身份是两个必要条件，不能因为其中一项较快就提前放行。

## 第二轮，加入模型和状态机

Agent 读取照片和语音前检查输入能力和访问许可。把媒体引用设置为短期测试凭证，在首次读取后使其过期，模拟恢复时无法再次取回。要求系统提示补交，不能把原文件当成空白照片继续判定。流中断时检查对话轮次是否仍未完成，已发起的工具按原操作号核实。

用独立 FSM 维护待核验、核验中、待人工和可维修四个状态。为易损件引入概率分支，保留计算方法和输入。Decision 根据固定策略将高风险结果转给工程师。构建一个恰好落在阈值的测试样本，确认比较包含等号与否符合业务约定。旧单重放时加载固定版本的规则、原事实和原概率回执。

## 第三轮，跨进程恢复

Workflow 创建人工任务并登记超时。让工程师意见在超时前提交，随后中断确认。进程重启后通过 Durable 恢复原任务，对照审批人、修订和任务标识。让另一个租户提交相同显示单号，确保不能推动该流程。若维修需要预留配件，单独启动子流程，在失败样本上验证补偿只释放本单实际占用的零件。

从 Scheme 发起一笔同类请求，使用相同的权限和截止时间。让节点进入挂起，在继续执行前撤回一项能力，检查恢复被拒绝并且没有第二次扣费。灰度时先让一个租户的新申请进入新部署，保留另一租户作对照。分别观察解释差异、人工比例、外部调用数和费用。撤回后旧单继续使用原版本直至终态。后面的实操资料展示如何验证持久证据和候选版本。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_core::JoinPolicy`](../../crates/parrot-orchestration/parrot-orchestration-core/src/join.rs#L8) enum L8|`All`、`Any`、`Custom`、`FirstSuccessful`、`Quorum`|`accepts_branch_failure`、`threshold`|
|[`parrot_orchestration_core::WaitHandle`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs#L266) struct L266|`key`、`reason`|—|
|[`parrot_decision_core::DecisionOutcome`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L680) enum L680|`Decided`、`Unknown`|—|
|[`parrot_orchestration_fsm_adapter::FsmOperation`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L546) enum L546|`Actor`、`Belief`、`Distribution`、`Evaluate`、`Replay`、`Simulate`、`Transition`|—|
|[`parrot_orchestration_agent_adapter::AgentActivityStatus`](../../crates/parrot-orchestration/parrot-orchestration-agent-adapter/src/lib.rs#L59) enum L59|`Cancelled`、`Completed`、`Failed`、`Paused`、`Running`、`Unknown`|—|
|[`parrot_orchestration_core::MediaReference`](../../crates/parrot-orchestration/parrot-orchestration-core/src/value.rs#L34) struct L34|`key`、`namespace`|—|
|[`parrot_orchestration_parrot_adapter::ActorStreamOutcome`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/stream/journal/receipt.rs#L10) enum L10|`Cancelled`、`Completed`、`Failed`|—|
|[`parrot_orchestration_scheme_adapter::SchemeOperation`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/control.rs#L12) enum L12|`Cancel`、`Events`、`Inspect`、`InspectSteps`、`Pause`、`Resolve`、`ResolveStep`、`Resume`、`Start`|—|
|[`parrot_orchestration_runtime::DurableNamespace`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1340) struct L1340|`application_id`、`run_id`、`runtime_id`、`tenant_id`|`check_run_scope`、`key`、`new`|

## 事件续读、回执丢失和库存接管

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

### 在重启后读取检查点之后的事件

使用专用隔离库并设置 `PARROT_ORCHESTRATION_DATABASE_URL`。第二条测试会为随机生成的测试应用删除一条事件，以检查序号缺口。未设置数据库连接时测试可能提前返回，不能据此验收。

```sh
cargo test --locked -p parrot-orchestration-runtime --lib control_plane_reads_committed_suffix_after_reopen
cargo test --locked -p parrot-orchestration-durable --features postgres --test runtime_atomic postgres_control_plane_pages_past_checkpoint_and_rejects_sequence_gaps
```

第一批先读完检查点中的事件。重建控制器后，以原游标读取新追加的一条。删除中间序号后，从缺口和相邻位置读取都应报错，零条探测也应拒绝跳过缺口。已翻过的历史不在当前页重新扫描。

以下 [T37-05.40](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37.json) 场景需要将 `PARROT_ORCHESTRATION_DATABASE_URL` 设为隔离的测试库。第一组验证自动续租、暂停、显式对账和缺回执不重发。第二组让子进程在取得回执后以 77 退出。接管者只根据部署和租户自动发现运行，检查新令牌递增且完成事件只有一条。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres supervisor::
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker::worker_restart_recovers_committed_result_without_redispatch
```

和 [T37-05.39](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c-durable.json) 的示例使用模拟订单。运行以下两组测试，第二组需配置专用测试库 `PARROT_ORCHESTRATION_DATABASE_URL`。检查提交回执丢失后只投递一次、冲突回滚后仍保留原检查点和事件、从旧快照补齐日志时不产生历史投递。 〔[T37-03.37](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c.json)〕

```sh
cargo test --locked -p parrot-orchestration-runtime --lib commit_tests
cargo test --locked -p parrot-orchestration-durable --features postgres --test runtime_atomic
```

### 确认外部结果和费用

先将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离的测试库。执行 `cargo test --locked -p parrot-orchestration-durable --all-features --test postgres idempotency`。核对 `postgres_idempotency_first_put_race_observes_committed_owner` 和 `postgres_idempotency_first_put_handles_repeatable_read_default`。前一事务回滚时后一个写入成功，前一事务提交时分别验证相同结果、冲突结果和令牌在途。未配置数据库时测试可能提前返回。 〔[T37-05.79](../../docs/progress/evidence/orchestration-postgres-idempotency-626525e0.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract service_restart_keeps_token_ownership_across_legacy_calls`。首次重启后旧客户端按键释放和写入均收到 `Fenced`，原令牌可以完成。再次重启后相同内容重放成功，不同内容返回 `Conflict`，读取仍为原值。若提交响应丢失，保持 Unknown，先用原键查询，不能据此重复执行副作用。 〔[T37-05.78](../../docs/progress/evidence/orchestration-idempotency-fencing-78ab8804.json)〕

在仓库根目录运行 `cargo test --locked -p parrot-app --features host --test trace_export`。确认 `official_proto_fixture_preserves_ids_times_types_and_escaped_text` 通过。样本记录的包版本是 `0.1.2`，本次构建为 `0.1.3`。检查导出值是否等于当前包版本，保留原始样本便于追溯。 〔[T37-09.132](../../docs/progress/evidence/orchestration-workspace-otlp-4f34908a.json)〕

先执行 `cargo run --locked -p parrot-orchestration-runtime --example orchestration_showcase`，查看并行分支汇总的 `output`。再执行 `cargo run --locked -p parrot-agent --example showcase`，核对 `provider=mock` 和 `mcp=ok`。两个示例演示各自的入口，无法证明已接入商业供应商。 〔[T37-09.140](../../docs/progress/evidence/orchestration-workspace-hosts-971d63d2.json)〕

运行 `python3 -B tools/orchestration_handoff.py --case scheme-schema --local-only --cycles 10`。双机先在受控 Linux 环境用 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib --no-run` 构建同一提交，再运行 `python3 -B tools/orchestration_handoff.py --case scheme-schema --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE" --cycles 10`。应交替出现两个方向且各轮摘要相同。测试控制器同时转发摘要和数据，生产部署必须使用独立可信的摘要来源。 〔[T37-09.142](../../docs/progress/evidence/orchestration-schema-deploy-a006a3dc.json)〕

执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib schema_pin_`。两个用例分别检查历史回执与目录重开。再执行 `cargo test --locked -p parrot-orchestration-runtime --lib schema_and_concurrency_pins`，确认更换资源上限或快照修订均拒绝旧检查点。 〔[T37-09.143](../../docs/progress/evidence/orchestration-schema-pin-4e339496.json)〕

在两台机器上检出同一提交并准备锁文件对应的依赖。Linux 上执行 `cargo test --locked --offline --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --all-targets --no-fail-fast`，再按 T37-09.142 运行双机用例。核对十条 cycle，两个方向各五次，摘要相同。依赖缓存缺项时补齐指定版本后继续使用 `--locked --offline`。 〔[T37-09.144](../../docs/progress/evidence/orchestration-schema-linux-ac492eef.json)〕

对照报告中的 recovery16 日志。创建、决议、取消三组操作分别在写入前和写入后发生读取授权过期。写入前返回 fenced，写入后返回 unknown，同一组后者多一条事件。业务侧遇到 unknown 应保留操作标识，恢复授权后核对记录再决定后续动作。 〔[T37-09.147](../../docs/progress/evidence/orchestration-postgres-recovery-2f430c01.json)〕

使用临时 PostgreSQL 并设置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `python3 -B scripts/orchestration_scenarios.py scheme-schema-postgres`。预期八项成功。参考独立工程 `src/schemas/deployment/signed.rs`，先冻结并导出快照，调用 `release` 绑定摘要，由独立签发端对 `signing_bytes()` 返回的原始字节执行 Ed25519 签名。发布端用 `install` 提交。断开原连接池，创建新连接恢复后，字符串价格应在派发前被拒绝，整数订单只执行一次。撤权后验证旧签名失效，重授后重新签发同一内容。 〔[T37-09.148](../../docs/progress/evidence/orchestration-signed-schema-8d7ce5b9.json)〕

按顺序查看控制器三条结果。active 对应权限代次 1，撤权后 revoked 为 2，应拒绝恢复。新密钥重新签发同一快照后 rotated 为 3，应恢复订单并拒绝原密钥。三条记录的快照摘要相同。 〔[T37-09.149](../../docs/progress/evidence/orchestration-schema-promotion-4863fe15.json)〕

对照 migFinalLocal 和 migFinalRemote 两份日志。远端应显示 worker_os 为 linux、remote_worker 为 true、role 为 schema_reader。正常和换钥后价格文本被拒绝，整数 5 经 Scheme 加一得到 6。撤权时 vm_results 必须为空。错误摘要反例应在执行工作进程前返回非零退出码。 〔[T37-09.151](../../docs/progress/evidence/orchestration-schema-worker-bd82df7e.json)〕

打开 approvalLocalFinal 和 approvalRemoteFinal 日志，找到 active、rotated 两行。SCHEMA_APPROVAL completed 3 7 7 8 1 表示版本从 3 到 7、输入 7、输出 8、调用一次。revoked 应保留版本 3，approval_completed 为 false，approval_results 为空。版本值仅为本批观测值。 〔[T37-09.152](../../docs/progress/evidence/orchestration-schema-approval-e21fff3e.json)〕

运行 `python3 -B tools/orchestration_schema_failover.py --local-only`。posted 的退出码为 87，账本有一笔金额 8，检查点 5 → 7。unposted 的退出码为 86，账本为空，两次查账均返回 Unknown，检查点保持 5。跨主机命令沿用 T37-09.151，必须重新编译两端程序。参考 `integration/parrot-scheme-rust-orchestration/src/schemas/deployment/signed/promotion/approval/ledger.rs`。 〔[T37-09.153](../../docs/progress/evidence/orchestration-schema-ledger-0726b6c1.json)〕

运行 `python3 -B tools/orchestration_schema_failover.py --local-only`。在结果中按 invoice_mode 查看 direct、resident、restartable。每种都应有 posted 和 unposted 各一行。常驻流程用 actor-ask 将审批值加一后交给记账端。跨主机使用 T37-09.151 的命令，须两端均包含本轮代码。 〔[T37-09.154](../../docs/progress/evidence/orchestration-scheme-resident-ledger-2da10f3b.json)〕

按 invoice_mode 筛选 direct、resident 和 restartable。独立账本模式的 ledger_outage 应为 SCHEMA_LEDGER unavailable 5。重启后 posted 应恢复到版本 7 并只留一笔，unposted 应保持版本 5 且账本为空。停库期间的连接关闭提示要与进程退出码和最终记录一起核对。 〔[T37-09.155](../../docs/progress/evidence/orchestration-scheme-independent-ledger-df2eafc7.json)〕

对隔离 PostgreSQL 配置 PARROT_ORCHESTRATION_DATABASE_URL 后运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts --lib schemas::deployment::signed::`。再运行 `python3 -B tools/orchestration_schema_failover.py --local-only`。检查代次 1 的正常恢复、代次 2 的撤权和代次 3 的重新签发，以及每行的 grant_digest。受控示例通过启动输入传递临时根，生产根应由部署平台单独预置。 〔[T37-09.156](../../docs/progress/evidence/orchestration-schema-authority-9d867e0c.json)〕

运行 `python3 -B tools/orchestration_schema_failover.py --local-only`，检查 root-rotated 的 epoch 为 2、检查点从 3 到 7。rotated 是发布密钥轮换，root-rotated 是管理根交接。比较 rootRed 与 rotTests 中的 regular_renewal_cannot_replace_the_signing_root。 〔[T37-09.157](../../docs/progress/evidence/orchestration-schema-rotation-cec7c00d.json)〕

在已提交候选中配置隔离 PostgreSQL，将 OUTPUT 指向新目录。执行 `python3.13 -B scripts/check_release_archives.py --offline --release-install --postgres-contracts --output-dir "$OUTPUT"`，再运行 `python3.13 -B scripts/publish_crates.py --verified-dir "$OUTPUT" --preflight`。预检不会上传。 〔[T37-09.158](../../docs/progress/evidence/orchestration-release-archive-fe647049.json)〕

在 Apple Silicon 上执行 `CARGO_TARGET_AARCH64_APPLE_DARWIN_RUNNER='env RUST_MIN_STACK=1048576' cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack -- --test-threads=1`。在 Intel Mac 上将变量名中的 AARCH64 换成 X86_64。核对 43 项通过和 0 过滤。 〔[T37-08.61](../../docs/progress/evidence/orchestration-agent-stack-52a49614.json)〕

运行 `cargo test --locked -p parrot-agent-durable --test child_run legacy_defaults`。两个调用方同时申请同一子任务，缺少原子能力的旧存储应返回错误，不生成新子记录，不更新现有版本。 〔[T37-08.62](../../docs/progress/evidence/orchestration-agent-store-defaults-bb181c51.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack child_ack::`。对比写入前失败、写入成功但丢回执和正常返回。前两者本地均为 Unknown，账本分别为 Running 和 Cancelled。正常返回后本地变为 Cancelled。新尝试接管本地记录后，旧回执不得修改它。 〔[T37-08.63](../../docs/progress/evidence/orchestration-agent-child-ack-d6371857.json)〕

运行 `CARGO_TARGET_DIR="$(mktemp -d)" cargo test --locked -p parrot-agent-mcp --test queued`。等待会话检查时分别取消任务或封存预算，观察下一次有效工具调用返回的额外帧数为零。HTTP 测试通过回环监听器检查是否有请求发出。跨版本比较时分别使用独立的构建目录，防止复用其他工作树的旧测试程序。 〔[T37-08.60](../../docs/progress/evidence/orchestration-mcp-queued-ed90b7be.json)〕

准备 PostgreSQL 17 工具后运行 `python3 -B tools/orchestration_payment_failover.py --case provider`。两行结果都应显示 `commit` 为 `Unknown`。`retained` 提升后已有 42 微单位和一张收据，`absent` 提升后仍保留 100 微单位、无收据。重新查账后两者均只有一次调用、一张收据与 42 微单位费用。省略 `--case provider` 可复验退款场景。 〔[T37-08.59](../../docs/progress/evidence/orchestration-provider-promotion-79d04d0d.json)〕

运行 `cargo test --locked -p parrot-agent-durable -p parrot-orchestration-agent-adapter --all-features --test child_run --test application_stack -- legacy_mode legacy_split`。配置隔离 `PARROT_ORCHESTRATION_DATABASE_URL` 后追加 `--include-ignored`。并发分类用例中两个连接都观察到修订号 7，分别声明有日志和无日志，只有一个推进到 8，另一方收到版本冲突。用 8 重复相同结论仍返回 8，反向提交失败。 〔[T37-08.58](../../docs/progress/evidence/orchestration-agent-legacy-mode-6e88fc94.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter -p parrot-agent-durable --all-features --test application_stack --test child_run -- omitted_journal journal_admission`。提供隔离的 `PARROT_ORCHESTRATION_DATABASE_URL` 后追加 `--include-ignored`。观察漏配实例提交完成和取消均被拒绝，关系修订号保持 0。原 Journal 确认后修订号为 1，计量为 16 字节和 1 次调用。 〔[T37-08.57](../../docs/progress/evidence/orchestration-agent-journal-mode-10c41094.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter --all-features --test application_stack -- provider_pending`。父流程用例先模拟供应商丢失回包，再以原版本核实输入 3、输出 4 字节的回执。原预留输入为 12 字节，最终只计 16 字节、1 次调用和 23 微单位。配置隔离 PostgreSQL 后追加 `--include-ignored` 运行双连接用例。 〔[T37-08.56](../../docs/progress/evidence/orchestration-agent-journal-proof-ea4ccf6e.json)〕

执行 `cargo test --locked -p parrot-agent-runtime --test runner -- provider_reservation::`。恢复端不登记原模型，分别以小于和大于预留的输入回执核对账务。再以相同版本重放，检查供应商和预估各调用一次。配置隔离数据库后执行 `cargo test --locked -p parrot-orchestration-agent-adapter --all-features --test application_stack -- --ignored provider_reservation_survives_independent_settlement`。 〔[T37-08.55](../../docs/progress/evidence/orchestration-provider-reservation-8b72646e.json)〕

运行 `cargo test --locked -p parrot-agent-runtime --test runner -- provider_deadline::`。分别以适配器、节点或图设置 50 毫秒期限，驱动阻塞 100 毫秒。检查准备超时没有派发。响应超时后按原回执恢复，计一次调用、12 输入字节和 2 输出令牌。 〔[T37-08.54](../../docs/progress/evidence/orchestration-provider-node-deadline-6b37a7ab.json)〕

运行 `cargo test --locked -p parrot-agent-providers --test router_deadline`。配置测试数据库后运行 `cargo test --locked -p parrot-agent-providers --features postgres --test postgres_usage -- deadline_ --ignored`。占满发送通道时应保留预留上限，复读核验后的账单仍只计 8 微单位。 〔[T37-08.53](../../docs/progress/evidence/orchestration-provider-deadline-40180926.json)〕

配置隔离测试库后运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker_late_`。第一个例子把节点时限设为 25 ms，执行器阻塞 80 ms 后返回成功，回执应为 `Unknown`。第二个例子只剩 25 ms 预算，核对扣减为 25 ms。第三个例子先拒绝 26 ms 的超报，再确认读取任务取消。 〔[T37-05.77](../../docs/progress/evidence/orchestration-worker-deadline-745c7164.json)〕

查看 `worker_interrupt_shutdown_while_renewal_is_locked`。测试先锁住工作行，确认心跳正在等锁，再发出停机信号。子任务必须在释放锁之前收到通知。释放锁后检查回执为 `Unknown`，操作号为 `pay-lost`，其他 Worker 无法再次领取。对照正常完成用例，子任务的取消标志应保持未设置。 〔[T37-05.76](../../docs/progress/evidence/orchestration-worker-cancellation-9096c71a.json)〕

用 `python3 -B tools/orchestration_queue_failover.py --case feed --local-only` 比较未确认和提交确认丢失两条路径。接管前游标分别为 1 和 2，之后均为 3。再将 `feed` 换为 `queue` 和 `classes` 核对普通队列与跨资源并行步骤。双机运行还需同版本 PostgreSQL 主备环境，验收记录中保留了每轮的镜像和二进制摘要。 〔[T37-05.75](../../docs/progress/evidence/orchestration-controller-matrix-6bfeafd7.json)〕

在隔离测试库设置 `PARROT_ORCHESTRATION_DATABASE_URL` 后执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- worker_batch_ worker_commit_delay`。批量测试用 `pg_blocking_pids` 和首行锁确认并发顺序，提交测试只在当前会话的临时队列表上延迟 450 毫秒。未设置数据库连接的提前返回不计验收。 〔[T37-05.74](../../docs/progress/evidence/orchestration-postgres-worker-delay-a9fb4eb6.json)〕

将 PostgreSQL 17 工具加入 PATH 后，用普通用户运行 `python3 -B tools/orchestration_inspection.py --local-only`。`replies` 记录服务侧查询结果。`before` 为 `[2,1,1]`，`after` 为 `[2,2,1,1]`，第二个 2 对应丢失的响应。`revision` 为 `[2,"conflict",null,null]`，表示旧查询被拒，重新加载后旧工作已失效。每轮使用独立临时库。 〔[T37-03.69](../../docs/progress/evidence/orchestration-inspection-handoff-60c08769.json)〕

执行 `cargo test --locked -p parrot-orchestration-runtime --lib inspection_`。按 PostgreSQL 测试约定设置隔离数据库后，执行 `cargo test --locked -p parrot-orchestration-durable --all-features --test postgres inspection_`。租户客户端查到两项工作，第一项排第 2。停止监听后查询报错，另一端领取高优先级工作并取得运行租约，重启监听后原客户端读到第 1 和新令牌。 〔[T37-03.68](../../docs/progress/evidence/orchestration-inspection-scope-71671141.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib recovery_identity_`。先看旧快照的自动查账和人工确认，再看两个错误操作号用例。最后一个并行场景中先完成右侧分支，左侧仍应保留等待键 `approval`，运行保持等待。 〔[T37-03.67](../../docs/progress/evidence/orchestration-legacy-resolution-6a2d2107.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib worker_queue_`。观察 `worker_queue_dropped_completion_preserves_the_live_claim` 在确认等待时取消，原持有者仍可续租。再看 `worker_queue_rechecks_expiry_after_lock_wait`，锁释放时旧令牌已失效，重新领取必须得到更大的令牌。 〔[T37-03.66](../../docs/progress/evidence/orchestration-memory-queue-421b2e1c.json)〕

执行 `cargo test --locked -p parrot-orchestration-fsm-adapter --all-features --lib lease_bound_`。派发意图回执丢失时检查业务调用为零；终态回执丢失时按原键查到终态，重试后业务调用仍为一次；只读恢复清理卡住时确认查询一次、派发零次。 〔[T37-10.64](../../docs/progress/evidence/orchestration-fsm-lease-bounds-27cc1cdd.json)〕

执行 `cargo test --locked -p parrot-decision-runtime --lib file_audit_archive`。Unix 上 11 项覆盖重启、撤销、损坏清单和链接拒绝。对照 da-red 与 da-default 日志中的五项同名测试。 〔[T37-10.65](../../docs/progress/evidence/orchestration-decision-archive-a004b80e.json)〕

执行 `cargo test --locked -p parrot-decision-runtime --lib audit_archive` 验证重置和验签。隔离数据库另跑 compiled_policy 的 postgres::archive::，观察第一个回执仍在偏移 1，第二次确认才到偏移 2。 〔[T37-10.66](../../docs/progress/evidence/orchestration-decision-versioned-archive-b24e497a.json)〕

使用隔离 PostgreSQL 运行独立消费工程的 postgres-archive 特性测试。第一次确认后丢应答并重启，第二次追加事件并发确认，再次重启后分别按原快照读取两份回执。 〔[T37-10.67](../../docs/progress/evidence/orchestration-decision-archive-ack-c97562b9.json)〕

执行 `python3 -B tools/orchestration_archive_failover.py`。核对四个 Unknown 及最终五项计数均为 2，保留和缺失时的提升状态应不同。 〔[T37-10.68](../../docs/progress/evidence/orchestration-decision-archive-ha-a5b46eb3.json)〕

执行 `cargo test --locked -p parrot-orchestration-fsm-adapter --all-features --lib dispatch_deadline_`。观察 `rechecks_after_completion_renewal` 和 `recovers_lost_terminal_ack` 两项，前者无新终态，后者能读回已提交回执，两条路径都保持业务仅执行一次。 〔[T37-10.63](../../docs/progress/evidence/orchestration-fsm-deadline-2d96f447.json)〕

在已提交、已缓存依赖的工作区执行 `python3.12 -B scripts/check_release_archives.py --offline --output-dir target/registry-audit`，输出目录须不存在。核对 `target/registry-audit/orchestration.json` 和六份 `.tests` 文件。执行 `python3.12 -B scripts/publish_crates.py --preflight --verified-dir target/registry-audit` 可联网只读比较公开版本。返回冲突或查询错误时应保留报告。 〔[T37-09.131](../../docs/progress/evidence/orchestration-release-inventory-69b1b942.json)〕

运行 `cargo test --locked -p parrot-orchestration-scheme-adapter --all-features --lib -- recovery_ memory_file_and_durable_enforce_the_same_contract invalid_terminal_never_reaches_external_store`。再运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml service_restart_after_lost_ack`，核对旧服务丢失回包后新 VM 拒绝异常修订，随后只接受一次合法结果。精确有理数恢复由 `exact_recovery_after_lost_ack` 单独验证。 〔[T37-09.130](../../docs/progress/evidence/orchestration-scheme-history-20b689d5.json)〕

用 `python3 -B -m unittest discover -s scripts/tests -p test_ci_cargo_test.py -v` 验证失败定位。用 `python3 scripts/ci_cargo_test.py --locked -p parrot-remote --test wal_contracts --no-fail-fast` 按目标复跑。临时工作区故意制造失败，用例校验非零状态和注解内容。 〔[T37-09.129](../../docs/progress/evidence/orchestration-ci-targets-cc3e3e32.json)〕

在 Unix 上通过 `PARROT_ORCHESTRATION_DATABASE_URL` 指向一次性 PostgreSQL 库，运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts control::subscription::archive:: -- --nocapture`。应有三项通过。归档用例先运行 Scheme identity 节点并领取首条，模拟运行已完成 61 天，移出事件段和检查点。依次移除、损坏、恢复各对象，核对游标不变。确认首条后领取下一条，回迁源数据并凭原收据读至末尾。其余两项核对游标写入后变更策略的返回结果。 〔[T37-09.128](../../docs/progress/evidence/orchestration-scheme-subscription-archive-2faa354e.json)〕

安装 PostgreSQL 17 并将工具目录加入 `PATH`，在仓库根目录运行 `python3 -B tools/orchestration_queue_failover.py --case scheme-subscription --local-only`。控制器创建临时主备库。首进程启动订单流程并领取首条，次进程接管后重复确认首条并领取第二条，第三个进程确认第二条、验证旧收据失效并读完余下事件。两轮均应看到 `events` 为 8、`calls` 为 `[1,0,0]`、`revisions` 为 `[1,3,16]`、`stale_rejected` 为真。 〔[T37-09.127](../../docs/progress/evidence/orchestration-scheme-subscription-handoff-04d73612.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml control::subscription::`。最大批次用例先确认第 0 条，再领取第 1 至 64 条。后端改为每页一条后仍能重放原批次。暂时移除第 64 条，确认应返回 `Integrity`，恢复历史并确认后才读到第 65 条。 〔[T37-09.126](../../docs/progress/evidence/orchestration-scheme-short-pages-0ee2959c.json)〕

先在构建日志中查找六行 `Verified packaged`，再打开 `orchestration.json` 的 `records`。以 `fsm-process` 为例，核对 `orchestration-locks/fsm-process.lock`、对应归档摘要和 `decision_recovers_lost_receipt_without_reexecuting_after_target_exit`。Scheme 的一个 mTLS 控制器工作进程入口由专门的控制器启动，普通测试显示忽略，不能计入通过数。 〔[T37-09.125](../../docs/progress/evidence/orchestration-registry-consumers-4d35bdc3.json)〕

执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml interrupt::`。先查看 `outer_timeout_does_not_reissue_scheme_call`，最大尝试次数为 3，宿主只能收到 1 次请求。再查看 `dropped_scheme_dispatch_recovers_original_operation`，新建 Runtime 并重开文件检查点，原标识仍可读，新宿主调用次数为 0。 〔[T37-09.124](../../docs/progress/evidence/orchestration-scheme-interrupt-59ac773c.json)〕

在主仓执行 `python scripts/ci_cargo_test.py --locked -p parrot-remote --test wal_contracts --bin interop-erl --bin interop-ray --bin interop-matrix --no-fail-fast`。确认 `repaired_tail_accepts_same_segment_append_and_reopen` 实际运行。Windows 下 `interop-matrix` 未启用测试，单看退出码会高估覆盖范围。 〔[T37-09.123](../../docs/progress/evidence/orchestration-windows-wal-9c37cd35.json)〕

检查预检报告中的 `packages` 和 `counts`。`conflict` 应先按双方摘要核实归档，再确认变更及下游依赖。`yanked` 不能复用，`error` 需排查并重查。已完成的演练由 4 个匹配、9 个冲突、26 个缺失变为 4 个匹配、35 个缺失。`missing` 只表示查询时未找到该版本。 〔[T37-09.122](../../docs/progress/evidence/orchestration-registry-preflight-53128312.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml projection::`。对照普通映射和同名符号、字符串键，再检查重复媒体来源、元数据和空引用。深度与节点数恰好到达默认上限时可以往返，超过上限时转换失败。 〔[T37-09.121](../../docs/progress/evidence/orchestration-scheme-native-projection-41cc5d2a.json)〕

执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml schemas::portable_schema_`。VM 返回 `(record (title text) (files (list (one-of null media))))` 后，冻结注册表，往返图片 URI、音频字节、视频对象引用和空值。另测类型替换、超限、兼容性收窄和字段伪装。 〔[T37-09.120](../../docs/progress/evidence/orchestration-scheme-media-schema-95f87682.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib -- restart::deadline_tests::`。独立服务在成功写入后扣留响应，客户端超时后通过原路由读回第 2 版并恢复新 VM。领取阶段未进入业务时仍为第 1 版。运行 `cargo test --locked -p parrot-orchestration-scheme-adapter --lib -- cancelled_queued_waiter` 验证取消排队任务后目录不会重建。 〔[T37-09.119](../../docs/progress/evidence/orchestration-scheme-io-deadline-8595f3fe.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib -- restart::settlement::invalid_failure_`。用例设总预算 1024 字节、已用 768 字节。空字段和 260 字节消息都不能结束等待。重启后通过 `reconcile_dispatch` 提供原作用域、等待记录和有效结果，观察第 2 版终态及新 VM 的 `2/3`。 〔[T37-09.118](../../docs/progress/evidence/orchestration-scheme-failure-receipt-5b2bab08.json)〕

用 `python3 apps/websearch/source_bundle.py --pack <输出目录>` 生成归档并在空目录解包。进入其中的 `parrot-websearch`，执行 `cargo test --locked --lib --all-features -p parrot-orchestration-durable -p parrot-orchestration-fsm-adapter`。离线复验依赖已缓存时追加 `--offline`。源码包清单与逐文件比对见证据中的 wbrebuild。 〔[T37-09.117](../../docs/progress/evidence/orchestration-source-bundle-4e81b95f.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib -- dispatch_unconfirmed dispatch_once_across_services`。模拟业务写入后回调报告未决，重启后核对第 1 版等待仍在。凭唯一回执提交第 2 版后，在新 VM 验证 `2/3`，再次读取不重复查账。 〔[T37-09.116](../../docs/progress/evidence/orchestration-scheme-dispatch-unknown-7969545b.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack agent_receipt::deadline::`。剩余 50 毫秒、授权耗时 35 毫秒时，5 毫秒执行可完成，30 毫秒执行应返回 Unknown。另测真实线程阻塞 80 毫秒后的业务调用次数。 〔[T37-08.52](../../docs/progress/evidence/orchestration-agent-deadline-4ecaa09b.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack -- journal_interruption_ journal_replay_rejects_unbound_child`。存储尚未提交时应查询到 Pending。延迟提交后两条恢复路径均复用一次业务执行的计量，子记录版本只增加一次。PostgreSQL 的复验命令见证据。 〔[T37-08.51](../../docs/progress/evidence/orchestration-agent-journal-interruption-8bc298ef.json)〕

运行 `cargo test --locked -p parrot-remote --lib mirror_control::receipts::tests` 验证首次创建、写者互斥、重开、错误存储和回执归属。再用 `cargo test --locked -p parrot-remote --test wal_contracts` 检查 WAL 恢复。 〔[T37-09.115](../../docs/progress/evidence/orchestration-actor-receipts-96f736e0.json)〕

在 Linux 运行 `cargo test --locked -p parrot-orchestration-scheme-adapter --features durable-service --lib file_publication_`，再移除过滤条件运行整套测试。跨机构建时核对传输前后的二进制摘要，容器命令见验收记录。 〔[T37-09.114](../../docs/progress/evidence/orchestration-scheme-linux-64368ce6.json)〕

运行 `cargo test --locked -p parrot-orchestration-scheme-adapter --features durable-service --lib file_publication_`。六项测试覆盖替换前过期、旧令牌、取消等待、目录同步失败和独立子进程。子进程退出码 42 表示存活持有人阻止抢占，43 表示持锁退出，父进程随后恢复写入。 〔[T37-09.113](../../docs/progress/evidence/orchestration-scheme-file-7ef628dd.json)〕

在独立 PostgreSQL 测试库设置 `PARROT_ORCHESTRATION_DATABASE_URL` 后，运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts --lib -- ::policy::callback::`。两条连接分别查询和发布权限。确认撤权后回调为零，等锁期间新增终态或等长内容变化时拒绝旧快照。 〔[T37-09.112](../../docs/progress/evidence/orchestration-scheme-callback-c6c09097.json)〕

在独立 PostgreSQL 测试库设置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-agent-providers --features postgres --test postgres_usage -- verified_bill_fences --ignored`。首帧可见，第二个连接池核账不受满通道阻塞，旧生产者终止后没有新增帧，已核账记录不变。 〔[T37-08.50](../../docs/progress/evidence/orchestration-provider-fence-dd05bfbc.json)〕

执行 `python3.12 -B tools/orchestration_handoff.py --case fsm-temporal --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$FSM_TEST" --local-bin "$LOCAL_TEST" --service-bin "$DURABLE_SERVICE" --cycles 4`。两台主机各派发两轮。前两轮目标已提交，后两轮目标未提交。检查结果依次为 `committed`、`committed`、`Unknown`、`Unknown`，每轮只记录一次 `fire`。 〔[T37-10.59](../../docs/progress/evidence/orchestration-decision-temporal-handoff-0ea1a705.json)〕

执行 `cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml temporal_process`。两种编码连续写入三个序号，逐次核对快照。让目标进程在转换前后分别退出，重启时切换编码，验证重复尝试和只读查账均未增加派发次数。 〔[T37-10.58](../../docs/progress/evidence/orchestration-decision-temporal-process-3e6170fd.json)〕

执行 `cargo test --locked --manifest-path integration/parrot-fsm-orchestration/Cargo.toml temporal_actor`。先验证 JSON 和 `+datum` 争抢同一序号时只有一方成功。再让服务提交后丢失响应，用原请求查账并检查派发次数。执行 `cargo test --locked -p parrot-orchestration-fsm-adapter --features actor native_temporal` 验证文件重开和去重窗口淘汰。 〔[T37-10.57](../../docs/progress/evidence/orchestration-decision-temporal-actor-cc43d8bf.json)〕

运行 `cargo test --locked -p parrot-orchestration-fsm-adapter --lib scope_tests::`。观察租户 `shop:eu` 和机器 `orders` 与租户 `shop` 和机器 `eu:orders` 的不同结果。测试还会启动子进程在标记写入后以 44 退出，父进程重开账本，两次执行只调用一次后端。 〔[T37-10.55](../../docs/progress/evidence/orchestration-fsm-scopes-18196a87.json)〕

运行 `cargo test --locked -p parrot-orchestration-fsm-adapter --lib receipt_tests::`。观察错误操作号和无法解码的回执均保留原操作号与 `Unknown`，重开文件后执行次数不增加。只有带匹配操作号的成功才能由 `lookup_terminal` 确认。 〔[T37-10.54](../../docs/progress/evidence/orchestration-fsm-receipts-cc5483c0.json)〕

运行 `cargo test --locked -p parrot-orchestration-fsm-adapter --lib lease_tests::`。五项用例检查派发、恢复、异常续租、租期与截止时间。再运行 `cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml` 检查独立进程恢复。对比两个工作树时分别设置 `CARGO_TARGET_DIR`，防止复用旧测试程序。 〔[T37-10.53](../../docs/progress/evidence/orchestration-fsm-handoff-57708430.json)〕

运行 `python3 -B tools/orchestration_payment_failover.py --host "$STANDBY_HOST" --port "$STANDBY_PORT" --cycles 2`，核对四行结果的 `remote`、`old_primary_stopped` 均为 true。每轮 retained 结算一笔 3000 最小货币单位的退款，absent 保留 Unknown 和原扣款。省略主机参数可运行同机对照。 〔[T37-06.51](../../docs/progress/evidence/orchestration-merchant-cross-host-8e507f8d.json)〕

准备 PostgreSQL 命令行工具，运行 `python3 -B tools/orchestration_payment_failover.py`。retained 返回 PAYMENT_SETTLED，absent 返回 PAYMENT_UNRESOLVED。merchant 的四列依次为交易数、累计已退金额、退款业务行数及金额。两种模式的首笔扣款均应可查。 〔[T37-06.50](../../docs/progress/evidence/orchestration-merchant-promotion-5746ee96.json)〕

可编译接入代码见 [payment.rs](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/payment.rs)。准备独立 PostgreSQL 测试库并设置 `PARROT_ORCHESTRATION_DATABASE_URL`，执行 `cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres payment::`。在 11 项中核对商户进程退出码 73、恢复后一次订单更新和一次费用结算。重复退款需等待原事务，重放后可足额退回余额。无数据库运行不计入验收。 〔[T37-06.49](../../docs/progress/evidence/orchestration-merchant-journal-d4ba624b.json)〕

运行下方支付测试时，确认 `saved_result_expires_while_charge_waits_for_record`、`incoming_charge_expires_while_waiting_for_record` 和 `first_charge_expires_before_partial_write` 均通过。三项都等待数据库确认写入已被阻塞，再等到凭证过期。重开连接后按缺失列表补证，父流程只完成一次，累计费用为 40 微单位。 〔[T37-06.48](../../docs/progress/evidence/orchestration-payment-expiry-2457848f.json)〕

在独立 PostgreSQL 测试库上复验支付凭证。先设置 `PARROT_ORCHESTRATION_DATABASE_URL`，否则数据库用例会提前返回。 〔[T37-06.47](../../docs/progress/evidence/orchestration-payment-a8a2c72f.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres workflow::external::signed::payment:: -- --nocapture
```

观察三条路径。第一条逐个修改商户、操作号、金额、币种、状态和退款原单并重新签名，父级检查点保持 Unknown。第二条在轮换后提交旧凭证，验证拒绝，再由两个连接提交相同的新凭证，只记一次运行费用。第三条首次 GET 返回费用和待处理状态，重连后只查询缺失的退款结果，父流程成功且再无待恢复项。测试不执行实际扣款或退款。

[T37-06.46](../../docs/progress/evidence/orchestration-http-settlement-1159fe85-workflow.json)、[T37-08.34](../../docs/progress/evidence/orchestration-http-settlement-1159fe85.json) 用独立 PostgreSQL 测试库设置 `PARROT_ORCHESTRATION_DATABASE_URL`。下列测试启用本机 HTTP 签名服务，使用受控模型与内存 MCP 账本。

```sh
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres http_child -- --nocapture
cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement -- --include-ignored --nocapture
```

1. 子流程结果成功而费用仍缺失时更换查询者。新查询者只查费用，错误租户、签名和角色均不改变缺失列表。最终父流程费用应为 40 微单位。
2. 模型调用超时后重新建立数据库连接池。找不到账单、路由不符或账单被篡改时保留 Pending 并返回 Unknown。可信凭证到达后确认 41 微单位，原模型调用次数保持 1。
3. 关闭未结算的 MCP 传输。模拟撤权、重放、跨会话和超预算账单，原预留应保持不变。提供有效凭证后关闭查账服务，再次对账仍能读到相同终态。
4. 生产联调时由独立业务系统核对真实金额和旧执行者权限，保留原账单与结算凭据。回环测试只证明客户端行为。

### 从原请求核对签名费用

在并行 Agent 节点保存授权后的原始上下文 `ctx`，用 `activity.pause_step(&ctx, "review")?` 暂停该分支，用 `activity.inspect_step(&ctx)` 检查状态，再用 `activity.resume_step(&ctx)?` 恢复。运行 `cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack control_lookup` 复验三项边界测试。 〔[T37-08.37](../../docs/progress/evidence/orchestration-agent-control-118c51ab.json)〕

设置隔离测试库的 `PARROT_ORCHESTRATION_DATABASE_URL`，执行 `cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack postgres::worker::concurrent_receipts -- --ignored --nocapture`。两条正常计量，两条无凭证，一条计费后收到取消。最后一条恢复后应计入 4 次调用、20 字节和 44 微单位费用，重复恢复被拒绝。 〔[T37-08.38](../../docs/progress/evidence/orchestration-agent-cancel-receipt-971548f3.json)〕

使用同一提交，在 Linux 执行 `cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack --no-run`。将生成的测试二进制绝对路径作为 `REMOTE_BIN`。控制机需要 PostgreSQL 17 工具，远端需 Docker 和兼容该二进制的镜像。SSH 需支持私有 Unix 套接字转发并已核验主机密钥。 〔[T37-08.39](../../docs/progress/evidence/orchestration-agent-handoff-31bcc388.json)〕

```sh
python3 -B tools/orchestration_postgres_handoff.py --case agent \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --cycles 8
```

两端轮流充当工作者。每轮检查退出码 77、两次旧写入拒绝、一笔账单，以及 2 次调用、32 字节、123 微单位费用。控制器创建专用 PostgreSQL 实例，用例结束后销毁。

使用上一节的工作者程序和私有 SSH 转发，另备远端 PostgreSQL 17 镜像。控制器会在两台机器创建隔离实例，要求远端使用非 root 账户，并允许双向 Unix 套接字转发。 〔[T37-08.40](../../docs/progress/evidence/orchestration-agent-replica-8abac768.json)〕

```sh
python3 -B tools/orchestration_agent_failover.py \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --standby-image postgres:17 --cycles 2
```

两轮交换工作者和恢复端，数据库始终由控制端主库切到 Linux 备库。核对 `blocked_write=SyncRep`、`old_primary_stopped=true`、`confirmed_state_preserved=true`、`unacknowledged_rows=0`。测试探测行独立于业务账单。

先运行 `python3 -B tools/orchestration_settlement_handoff.py --local-only`。双机按报告在 Linux 构建 `settlement` 和 `postgres` 两个测试程序，再从控制端执行 `python3 -B tools/orchestration_settlement_handoff.py --host "$TEST_HOST" --port "$TEST_PORT" --image "$WORKER_IMAGE" --agent-bin "$AGENT_BIN" --durable-bin "$DURABLE_BIN" --pg-image postgres:17`。三种场景应各有两条结果，`writer` 与 `holder` 分居两端，每轮日志中的到期时间都应落在数据库实际观察到的等待期间。 〔[T37-08.49](../../docs/progress/evidence/orchestration-settlement-locks-ee457352.json)〕

设置 `PARROT_ORCHESTRATION_DATABASE_URL` 指向独立测试库。运行 `cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement expired_ -- --ignored --nocapture` 和 `cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres expired_fact_does_not_fill -- --nocapture`。两项 Agent 测试和一项普通节点测试都应在确认数据库锁等待后才触发过期。重新查账应使用原操作号，模型请求次数应仍为一。 〔[T37-08.48](../../docs/progress/evidence/orchestration-settlement-validity-ee01399e.json)〕

在仓库根目录执行以下命令。stdio 用例使用本地 Python 3 子进程，HTTP 用例监听回环地址，无需外部计费服务。 〔[T37-08.47](../../docs/progress/evidence/orchestration-mcp-inflight-e4ba91a8.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement inflight:: -- --test-threads=6
```

六项均应通过。测试等待旧请求到达后再结清原账单并建立新预留，最后放行旧响应。旧实例返回 `OutcomeUnknown`，旧回调次数为零，新预留与接管时逐字段一致。

沿用下方 T37-08.45 的两端程序和环境变量，另需 Linux 主机本地已有 `postgres:17` 镜像。仅在隔离环境运行，控制器会停止它创建的临时主库。第一组切断同步复制，第二组让备库先刷盘并推迟重放。 〔[T37-08.46](../../docs/progress/evidence/orchestration-mcp-promotion-baba2a31.json)〕

```sh
python3 -B tools/orchestration_agent_failover.py --case mcp --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE" --cycles 2
python3 -B tools/orchestration_agent_failover.py --case mcp --retain-settlement --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE" --cycles 2
```

两组都应看到 `worker_wait=SyncRep`、`interrupted_settlement=Unknown`、`original_endpoint_reconnected=true`、`stale_rejected=true`。第一组应为 `recovery=reconcile`，第二组应为 `recovery=replay`，第二组查询原账单的服务若再次被调用会直接失败。停主到重新绑定地址之间，原套接字可能短暂报连接失败。

在 Linux 和本机使用同一提交。在 Linux 执行第一条命令，将生成的测试程序绝对路径设为 `REMOTE_BIN`。本机准备 PostgreSQL 工具、可转发套接字的 SSH 连接及已有的受信 Linux 运行镜像，再执行第二条命令。 〔[T37-08.45](../../docs/progress/evidence/orchestration-mcp-handoff-96b9e08a.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement --no-run
python3 -B tools/orchestration_postgres_handoff.py --case mcp --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE" --cycles 4
```

每轮 `state` 应为 `6|5|6`，`stale_rejected` 为真。费用等于两次调用的固定费用 14 加两倍载荷字节数。若同一提交的任一端缺失测试用例，控制器必须失败。

在仓库根目录运行以下两组测试。第一组核对取消、计量与恢复前克隆的额度，第二组用两个独立文件账本实例和本地 HTTP 服务复现会话接管。 〔[T37-08.44](../../docs/progress/evidence/orchestration-mcp-settlement-16956f6f.json)〕

```sh
cargo test --locked -p parrot-agent-mcp -p parrot-agent-provider-api settlement_
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml ledger_fenced_connection
```

旧会话第一次关闭和重复关闭都应返回 `OutcomeUnknown`。服务端不应收到新请求。新持有人的预留记录应逐字段不变，并能独立关闭。

在隔离 PostgreSQL 环境下运行以下测试，分别核对进程内直接终止和共享队列的七路并发结果。 〔[T37-08.43](../../docs/progress/evidence/orchestration-agent-direct-69bb9f15.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack stopped_journal_direct
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack concurrent_receipts_are_isolated -- --ignored
```

进程内失败和取消均结算 123 微单位费用。并发用例的失败与取消分别使用 5 和 6 次调用、25 和 30 字节、55 和 66 微单位费用。两项无凭据结果保留 Unknown。

先把 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离 PostgreSQL，然后运行以下用例。 〔[T37-08.42](../../docs/progress/evidence/orchestration-agent-stopped-ed6a9a82.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack stopped_journal -- --include-ignored
cargo test --locked -p parrot-agent-runtime --test runner provider_cancel_without_receipt
```

分别让计费节点失败和确认取消，首次终态写回被故障注入打断。只读查询后修订号仍为 0，并发确认后为 1。重读父检查点应看到父子合计 2 步，2 次外部调用、32 字节、123 微单位费用。Provider 用例连续读两次仍为同一待核账请求。

在上一节的隔离环境中逐个中断业务连接。先运行保护测试，再交换两端角色。 〔[T37-08.41](../../docs/progress/evidence/orchestration-agent-lost-ack-b0f019e0.json)〕

```sh
python3 -B -m unittest -v tools.tests.test_orchestration_agent_failover
for phase in charge journal
do
  python3 -B tools/orchestration_agent_failover.py \
    --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
    --image "$TEST_IMAGE" --standby-image postgres:17 --cycles 2 --interrupt "$phase" || exit 1
done
```

两类中断都要看到工作者退出码 78、`bills=1`、`stale_rejected=2`。在 charge 场景核对 `agent-billing` 的 INSERT 和 `reservation_retained=true`。在 journal 场景核对 `agent-owner-journal` 的 COMMIT、`settlement=Completed` 及 2 次调用、32 字节、123 微单位费用。

设置 `PARROT_ORCHESTRATION_DATABASE_URL` 为隔离的 PostgreSQL 测试库，运行以下命令。 〔[T37-08.36](../../docs/progress/evidence/orchestration-agent-drop-cas-e8a6752d.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack drop_during_terminal_cas -- --include-ignored
```

三项测试覆盖提交前后两个中断时点。核对业务执行 1 次、恢复 2 次、最终修订号 1。每次计量证明包含 2 次外部调用、32 字节及 123 微单位费用。

先设置隔离的 PostgreSQL 测试库，执行以下命令。 〔[T37-08.35](../../docs/progress/evidence/orchestration-dispatch-receipt-afba1f86.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement dispatch:: -- --include-ignored --nocapture
```

1. 普通注册的网关不应携带账务标识。显式启用的网关缺少预留时不能派发。
2. 同时发出普通和流式请求，测试服务只从原始请求头取得标识。断开连接并交叉提交另一笔的签名账单，原预留须保持。正确账单到达后应为 2 次调用、合计 54 微单位。
3. 令模型正常返回，预留已占满全部费用额度时第二笔请求应在发送前被拒。独立账单核准后检查数据库实际分配为 42 微单位。
4. MCP 初始化、通知和关闭应携带同一个标识。关闭后仍不可重新开户，错误标识拒绝，正确签名回执才允许结算。

### 接管库存等待

运行 `python3 -B tools/orchestration_scheme_mtls.py --migrate-service --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE"`。八条结果的 restored_service 均应为 `MTLS_BACKEND linux promoted unix`。允许恢复的四轮须有 `old_identity=retired-rejected`。其余四轮因策略失效在绑定前拒绝。 〔[T37-05.72](../../docs/progress/evidence/orchestration-scheme-migrate-ce2afa0a.json)〕

检查控制器输出。所有 owner 都应返回 unknown。退出码 87 对应版本 1 和 pending，退出码 88 的正常接管应恢复版本 2 及精确值 2/3。撤权时策略修订为 2，重新授权时为 3，两者恢复结果均为 denied。双机每轮的 partition 应为 true。快照摘要用于核对同一轮数据，各轮使用独立标识。 〔[T37-05.71](../../docs/progress/evidence/orchestration-mtls-promotion-2cb97362.json)〕

将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向可丢弃的测试库，执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts live::mtls::policy::domain`。核对代理未转发时路由行数为零，未绑定授权的服务无法创建等待。新池搭配旧读取器恢复失败，改用新日志构造的读取器后恢复原路由并在新 VM 得到精确值 `2/3`。 〔[T37-05.70](../../docs/progress/evidence/orchestration-policy-domain-0fb6d92d.json)〕

设置 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离测试库，执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts live::mtls::policy -- --nocapture`。测试锁住等待流的订阅头，通过 `pg_blocking_pids` 确认事务阻塞，再由另一连接池撤权。解除阻塞后应返回 Fenced，等待版本为 1，事件和订阅各 2 行，订阅头为 1。业务已派发时还应保留一条领取记录，回调只执行一次。 〔[T37-05.69](../../docs/progress/evidence/orchestration-policy-cas-5101b7eb.json)〕

在仓库根目录执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml live::mtls`。观察明文、无客户端证书、缺失或错误 ALPN 均无法取得应用响应。`restart_tls::commit_boundary` 在终态写入前以 87 退出，写入后以 88 退出。两次调用都返回 Unknown。新进程使用新的证书与原存储，前者读回原始等待记录，后者读回版本 2 并在新 VM 中恢复精确数 `2/3`。执行 `cargo test --locked -p parrot-orchestration-durable --no-default-features --features service-mtls --doc` 编译接入示例。 〔[T37-05.68](../../docs/progress/evidence/orchestration-service-mtls-5dc2ec00.json)〕

在隔离的 PostgreSQL 测试库运行以下命令。测试账号需要建表权限，并能查看本库会话的阻塞关系。先检查连接变量，避免缺少实库时跳过用例。 〔[T37-05.67](../../docs/progress/evidence/orchestration-feed-expiry-6483e3a5.json)〕

```sh
export PARROT_ORCHESTRATION_DATABASE_URL="${TEST_DATABASE_URL:?set an isolated test database URL}"
cargo test --locked -p parrot-orchestration-durable --features postgres \
  --test postgres feed_expiry:: -- --nocapture --test-threads=5
```

测试先锁住 `orchestration_feed_heads` 的运行记录，通过 `pg_blocking_pids` 确认写者等待，再按数据库时间等待到期并解锁。检查七项全部通过。跨运行场景应在重新领取后分别得到序号 1、2、3，对应安排、领取和确认。失效的尝试不得消耗序号。

**验证查账路径** 〔[T37-05.66](../../docs/progress/evidence/orchestration-http-core-61466367.json)〕

在仓库根目录运行以下命令。后两条需要已设置 `PARROT_ORCHESTRATION_DATABASE_URL` 的隔离测试库。

```sh
bash tools/orchestration_durable_dependencies.sh
cargo test --locked -p parrot-orchestration-durable --no-default-features --features receipt-http-core --lib postgres::receipt_http::tests
cargo test --locked -p parrot-orchestration-durable --no-default-features --features receipt-http-core --test postgres production::operation_receipts::
cargo test --locked -p parrot-orchestration-agent-adapter --features receipt-http --test settlement -- --include-ignored
```

检查 `receipt-http-core` 和 `agent-http` 段均无 Workflow。传输测试使用本地回环服务。超过 8 MiB 或报文截断都不能得到有效回执。结算测试模拟服务重启后读取原操作账单，确认不会再次派发。

**独立运行 PostgreSQL 存储** 〔[T37-05.65](../../docs/progress/evidence/orchestration-postgres-core-fb27aa00.json)〕

把 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离的 PostgreSQL 测试库，在仓库根目录分开运行以下命令。

```sh
psql "$PARROT_ORCHESTRATION_DATABASE_URL" -Atc 'show server_version'
bash tools/orchestration_durable_dependencies.sh
cargo test --locked -p parrot-orchestration-durable --no-default-features --features postgres-core --test postgres --test runtime_atomic
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack -- --include-ignored
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres
```

确认依赖清单的 `postgres-core` 段仅有三个 Parrot 包。精简版运行 `standalone_rejects_reserved_nodes_before_supervisor_admission`，两版都运行 `postgres_detached_inbox_receipts_cannot_enter_event_history`。若数据库变量缺失，部分测试会提前返回，此时不计为验收。

**验证取消与旧回执兼容** 〔[T37-05.64](../../docs/progress/evidence/orchestration-application-cancel-19646037.json)〕

先将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离测试库。未配置时测试可能直接返回，不能作为验收依据。

```sh
psql "$PARROT_ORCHESTRATION_DATABASE_URL" -Atc 'show server_version'
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres supervisor::application_wait::cancellation_ -- --nocapture
```

三个场景分别验证部署不一致时未新增命令和唤醒、旧版证明经重开恢复、错误尝试号和冲突证明修复后终止且不重复执行业务。详见[测试源码](../../crates/parrot-orchestration/parrot-orchestration-durable/tests/postgres/application_wait.rs)。

**独立文件存储与重开恢复** 〔[T37-05.63](../../docs/progress/evidence/orchestration-durable-standalone-b0706ad3.json)〕

在仓库根目录执行下列命令。第一个命令分别检查精简库、Scheme、Actor、FSM 和 MCP，第二个命令运行临时目录中的租约示例。后两个命令在两种配置中验证收件回执边界。

```sh
bash tools/orchestration_durable_dependencies.sh
cargo test --locked -p parrot-orchestration-durable --no-default-features --doc
cargo test --locked -p parrot-orchestration-durable --no-default-features --lib file_receipt_
cargo test --locked -p parrot-orchestration-durable --lib file_receipt_
```

[可运行示例](../../crates/parrot-orchestration/parrot-orchestration-durable/src/lib.rs) 用同一命名空间重开文件。第一次取得租约后第二个实例不能抢占。释放并重新取得租约后，旧令牌再次释放必须得到 `Fenced`。示例中的临时目录随测试结束销毁，业务部署须使用固定目录。回执专项各应通过三项，覆盖旧历史保持、无效写入拒绝及事件与待发送消息一起回滚。

设置 `PARROT_ORCHESTRATION_DATABASE_URL` 指向可丢弃的测试库，执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres legacy_conflict`。四项用例会写入模拟旧记录。检查两轮恢复后业务写入保持 2 次、预留保持 8。提交前才遇到的冲突导致检查点提交失败，原检查点与证据保留。切勿对业务库运行故障注入测试。 〔[T37-03.65](../../docs/progress/evidence/orchestration-legacy-conflicts-bcf984f5.json)〕

在 PATH 加入 PostgreSQL 工具，运行 `python3 -B tools/orchestration_queue_failover.py --case classes --local-only`。第 86 号中断发生在 CPU 已保存结果而 provider-call 尚未完成时，预期 `finished_before=1`、`reconciled=1`。第 87 号中断时两条结果均已保存，预期值分别为 2 和 0。两轮均检查 `reserved=8`、`settled=2`、`released={}` 和旧写入拒绝。详见双机日志的四轮角色互换。 〔[T37-03.64](../../docs/progress/evidence/orchestration-class-handoff-000eca95.json)〕

使用测试数据库运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres stream_rejects_cursor_rollback` 前先设置 `PARROT_ORCHESTRATION_DATABASE_URL`。验证确认第一条后、第二条已发出时删除第一条的确认记录，流返回 `Conflict`，消费位置仍为零。运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test feed` 检查异常响应和丢失确认。 〔[T37-03.63](../../docs/progress/evidence/orchestration-feed-validation-472cec78.json)〕

运行 `python3 -B tools/orchestration_queue_failover.py --case feed --local-only`。控制器创建 PostgreSQL 主备，先处理第一条消息。`unacked` 在收到第二条但尚未确认时退出，接管方从位置 1 收到相同事件号。`commit` 在第二条确认事务等待复制时断连，备用库追平后从位置 2 继续。两轮最终位置都是 3。旧消费者尝试确认前两条时应失败，其他消费者仍在 0。双机参数沿用队列接管用例。 〔[T37-03.62](../../docs/progress/evidence/orchestration-feed-promotion-8a3892aa.json)〕

在队列主备演练输出中按 `exit` 查看恢复方式。81 表示第一笔业务写入后进程退出，恢复先保留 Unknown，取得签名结果和用量后再运行第二个节点。82 表示两个回执已在队列中，恢复无需再调用执行器。检查 `effects` 仅有 step 和 step-b 各一条，`reserved` 为 8，`settled` 为 2，`stale_rejected` 为 true。双机运行时还要检查两种退出码分别覆盖 local 和 remote 初始执行者。 〔[T37-03.61](../../docs/progress/evidence/orchestration-queue-promotion-2f486a8d.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib tests::resolution_tests::`。观察 `unknown_confirmation_is_not_repeated_after_cache_write_failure` 中业务确认成功后首次缓存写入失败。改值重试被拒，原值重试两次仍只确认一次。设置独立测试库 `PARROT_ORCHESTRATION_DATABASE_URL` 后，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres supervisor::application_wait::resolution_intent_survives_reconnect_and_missing_idempotency_result -- --exact`。第二连接池删除测试命名空间的一条回执，再按原步骤重建索引并检查事件、版本和执行次数。 〔[T37-03.60](../../docs/progress/evidence/orchestration-resolution-intent-e58d5533.json)〕

运行 `python3 -B tools/orchestration_handoff.py --case scheme-step --local-only`。外部工程 `src/control/step.rs` 启动两个等待 `approval` 的节点，先试只读越权、歧义键和分数版本，确认快照未变。新宿主按原步骤号提交右侧的 `2/3`，只剩左侧等待。再次重启并重放，拒绝变更载荷和用旧版本批准左侧。读取新版本后提交 `1/3`。第四个进程重放右侧命令仍得到 `waiting`，独立查询检查点确认 `completed` 和精确值 `1/3`。每个恢复进程都检查执行器调用次数为零。 〔[T37-03.59](../../docs/progress/evidence/orchestration-step-command-1714d25e.json)〕

假设并行审核的两个节点都等待 `approval`。从当前检查点的 `active_nodes` 按业务节点选择目标。将该条记录的 `context.step_id`、等待键和已核实的结果组成 `StepResolution`。遇到 Unknown 时使用该记录的 `operation_id`。调用 `durable.resolve_step(command_id, run_id, resolution)`。若返回另一个节点的 Waiting，读取新检查点确认剩余节点，切勿把旧结果转交给它。监督器接管时使用 `supervisor.resolve_step(run_id, checkpoint_version, resolution, &stop)`，版本过期时先读取新快照。 〔[T37-03.58](../../docs/progress/evidence/orchestration-step-resolution-87ac7e34.json)〕

```sh
cargo test --locked -p parrot-orchestration-runtime --lib tests::resolution_tests::
export PARROT_ORCHESTRATION_DATABASE_URL="${TEST_DATABASE_URL:?set an isolated test database URL}"
cargo test --locked -p parrot-orchestration-durable --features postgres \
  --test postgres supervisor::application_wait::shared_wait_key_survives_takeover_and_step_resolution -- --exact
```

先让第二个节点返回回执，核对第一个节点仍处于等待。用原版本提交第一个节点结果应被拒绝。读取新的检查点版本后再次提交，两个节点各执行一次，等待通知归零。

用独立测试数据库设置 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行等待迁移专项。 〔[T37-03.57](../../docs/progress/evidence/orchestration-wait-routing-2c5a6bf5.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres supervisor::application_wait:: -- --nocapture
```

同键用例分别运行纯库存图和混合图。只写入同键审批或子流程回执时不产生恢复报告，发送库存通知后执行器查证，首次执行计数仍为一。并行迁移用例先漏配第二个节点，整批回滚，补齐后两个并发绑定请求均识别两个等待。迁移重试不能清除之前的通知。

用已设置 `PARROT_ORCHESTRATION_DATABASE_URL` 的独立测试库执行以下命令。测试需要真实 PostgreSQL，库存回执由测试执行器模拟。未设置连接时测试会提前返回，不能作为验收。 〔[T37-03.56](../../docs/progress/evidence/orchestration-application-wait-c6d2918c.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres application_wait -- --nocapture
```

1. 先让库存节点返回 Waiting。错租户、错步骤、过期修订和错误操作号均须拒绝。重复通知后暂不给凭证，原检查点应保持不变。
2. 将库存回执标为就绪，同时启动两名恢复者。只允许一名提交，业务执行次数仍为一次，完成后通知数为零。
3. 注册 Receipt 后在首次通知前改用 Passive 接管，取消应失败。反向测试先接受 Passive 取消，再尝试用 Receipt 完成。错误接管应失败，原策略接管后为 Cancelled，迟到回执无效。
4. 让节点返回 Unknown。即使注册了 Passive 也不能直接取消。提供原操作的可信结果后再恢复。

### 查询排队位置和运行租约

执行 `cargo test --locked -p parrot-orchestration-runtime --lib inspection_tracks`。旧版工作项不计入队列。新工作项排在第 1，领取后没有排队位置，退回后重新出现。另一个租户的读取应被拒绝。 〔[T37-03.55](../../docs/progress/evidence/orchestration-inspection-efd72458.json)〕

设置隔离测试库的 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres inspection_tracks -- --nocapture`。更高优先级的同租户任务使本运行排第 2，另一租户不影响排序。领取前者后本运行排第 1。重建客户端后读取接管者的租约，释放或过期后读取空值。旧检查点修订和错误 token 均应失败。

## 并行付款与审批

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

先验证子流程预算和并发启动。

```sh
cargo test --locked -p parrot-workflow-runtime --lib subflow_charges_actual
cargo test --locked -p parrot-orchestration-durable --lib subflow_start_has_one_owner
```

子流程用掉唯一一次调用后，父流程下一节点会被拒绝。上限为两次时，子流程预留两次只用一次，
父流程还能使用一次。文件存储用例让八个实例竞争启动权，只有一个成功，重开后能读到相同用量。

在仓库根目录运行以下定向测试。

```sh
cargo test --locked -p parrot-orchestration-runtime --lib parallel_reconciliation_preserves
cargo test --locked -p parrot-orchestration-runtime --lib sibling_unknown_is_durable
cargo test --locked -p parrot-orchestration-runtime --lib run_quota
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test resource_budget
```

模拟付款回执丢失、审批未完成、检查节点失败或取消。审批完成后仍应看到付款结果未知。
付款对账完成后应返回原失败或取消，不能再调度下游。文件恢复用例验证重启后额度仍已消耗，
换租户、延长期限或扩权都会被拒绝。以上用例不调用真实支付服务。

在隔离的 PostgreSQL 17 空库中配置 `PARROT_ORCHESTRATION_DATABASE_URL`，执行下面的命令。未设置数据库连接时条件测试会提前返回，不能计作数据库验收。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set a disposable test database URL}"
export PARROT_ORCHESTRATION_DATABASE_URL
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- --nocapture
```

检查首写竞争只有一个成功者、outbox 内容冲突后版本和事件不变、16 方并发 claim 只有一个持有者、旧令牌失效、定时器按 run 隔离。备份恢复流程及逐表校验见 [单实例收据](../../docs/progress/evidence/orchestration-postgres-live-db6b657e.json)。

复现运行租约接管可单独执行以下用例。子进程取得首代令牌后直接退出，父进程在数据库判定过期后领取第二代，验证旧令牌无法写入，续租新令牌并提交。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set a disposable test database URL}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- postgres_worker_exit_recovers_run_lease_without_deleting_the_generation --exact --nocapture
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- postgres_blocked_ --nocapture
```

第二条测试命令通过 `pg_blocking_pids` 确认写入者正在等待行锁，等数据库时钟越过有效期才解锁。检查旧工作进程收到 Fenced，且 checkpoint、事件、outbox 均未部分提交。

在 macOS 或 Linux 上使用非 root 账户，将 PostgreSQL 17 的 bin 目录加入 PATH。可在项目根目录启动临时 Unix socket 主备并复现切换。脚本需要 initdb、pg_ctl、pg_basebackup、psql、Python 3 和 Rust，退出时清理两个临时实例。

```sh
python3 tools/orchestration_postgres_failover.py --cycles 10
```

每轮结果的 `standby` 应为 `2|8|1|1`，依次表示版本、代次、事件数和效果数。`promoted` 应为 `f|3|9|1|1`，其中 f 表示新主库已退出恢复模式。普通单实例 cargo test 仅检查重连路径。

#### 跨主机租约接管

准备具有非交互 SSH 权限的 Linux 验证机、支持 StreamLocal 转发的 SSH 和已安装的兼容 Docker 镜像。本机需要 PostgreSQL 17 工具、Rust 和 Python 3。两端检出相同提交。在 Linux 端编译并从 Cargo 输出中取得可执行文件绝对路径，容器内构建时转换为宿主机路径。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres --no-run
```

在本机运行以下命令。默认数据库访问仅通过临时 Unix socket，远端镜像须支持上一步构建的测试程序。

```sh
python3 -B tools/orchestration_postgres_handoff.py --host "$LAB_HOST" --port "$LAB_PORT" \
  --remote-bin "$LINUX_POSTGRES_TEST_BIN" --image "$LAB_IMAGE" --cycles 6
```

普通集成测试默认忽略此用例，控制器会按角色显式执行。观察 owner 交替为 remote 与 local，各轮 owner_exit 为 71，stale_rejected 为 6，state 为 `2|2|1|1|0`。

验证写入完成但客户端未收到成功回执时的行为，可在相同环境下运行以下命令。检查每轮 commit 与 nack 均返回 Unknown，并通过独立连接读取真实写入结果。attempts 应为 1。

```sh
python3 tools/orchestration_postgres_failover.py --lost-ack --cycles 10
```

数据库延迟和连接中断与常驻 Runtime 同时执行的命令及指标口径见[常驻 Runtime 短时故障复验](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md#1891-常驻-runtime-短时故障复验)。

分离构建和运行可用以下命令。选择空目录，并将同一版本的验证脚本和程序目录以只读方式提供给非 root 运行账户。

```sh
CARGO_TARGET_DIR=target python3 -B docs/conformance/orchestration_soak.py --prepare "$ARTIFACTS" --postgres
python3 -B docs/conformance/orchestration_soak.py --prepared "$ARTIFACTS" --postgres --seconds 86400 --interval 60
```

启动行包含源码版本和输入摘要。每轮记录包括常驻运行数、内存、延迟窗口内的完整运行数和事务中断结果。进程退出后检查最终时长、摘要和返回码。仅有启动行和中间样本不足以通过长稳验收。

验证客户端在丢失成功响应时如何恢复，可在同一隔离数据库执行下列用例。测试父进程会断言服务子进程在提交后以 72 退出，另一个实例看到版本 2 和唯一一份事件与效果，恢复后版本更新为 3。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set a disposable test database URL}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- postgres_tcp_replicas_reconcile_committed_reply_loss_and_fence_old_owner --exact --nocapture
```

使用同一个隔离数据库运行定时器用例。观察四个并发领取任务跳过锁定行，解锁后只能再领一次。另有测试将代次设为 bigint 上限，检查没有任何行被部分领取。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set a disposable test database URL}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- postgres_timer_ --nocapture
```

Runtime 的五类 store 都有内存合同。文件部署使用 `parrot-orchestration-durable`。

```rust
let root = tempfile::tempdir()?;
let checkpoints = Arc::new(FileCheckpointStore::new(root.path()));
let idempotency = Arc::new(FileIdempotencyStore::new(root.path()));
let events = Arc::new(FileEventStore::new(root.path()));
let durable = DurableRuntime::new(runtime, checkpoints, idempotency)
    .with_event_store(events);
let result = durable.run("request-1", "run-1", input).await?;
```

运行在每个节点开始前写入活动节点快照。进程在节点执行期间中止时，恢复会把结果视为未知并拒绝自动重放。供应商或公司平台完成对账后，使用原 operation id 显式继续。

```rust
let result = durable
    .resolve("request-1", "run-1", operation_id, reconciled_output)
    .await?;
```

幂等 store 的 claim、release 和 put 保护并发请求。`MemoryControlPlane` 在启动后台任务前先校验 `RunRequest.capabilities` 是否属于 runtime 授权集合，再 claim 幂等租约，因此未授权能力不会启动后台流程，并发相同 key 的第二个 Start 会明确返回 in-flight rejection。EventStore 以 event id 去重，CAS 冲突、租约冲突和重复定时器都会返回结构化错误。PostgreSQL adapter 的 `read_from` 使用 SQL cursor 分页，`limit == 0` 不消费记录，Atomic commit 对批内重复 event id 保持输入顺序并只提交一份相同事件。PostgreSQL 跨主机、多副本和主库崩溃恢复仍需独立验收。

控制面命令也按 tenant 隔离。command id 的去重结果绑定 owner tenant，Cancel、Pause、Resume、Resolve 和 AcceptExternalEvent 在操作 run 前检查 tenant，跨租户请求不会泄露 run 是否存在。

## 候选版本预热与退休

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/ORCHESTRATOR_HEALTH.md)。

准备一份候选节点清单和对应的控制器配置。配置中的 seeds 必须与这份清单一致。保留原来的业务地址和运行节点，执行：

```sh
parrot-app stage --manifest application-v2.toml --config candidate-controller.toml --inventory candidate-nodes.toml
```

命令按 placement 和依赖顺序在候选节点创建真实组件，检查实例状态，并在返回前核对各组件的部署代次。候选节点需要支持 `StageComponent`。已存在的同名组件会使创建失败，包括配置完全相同的组件。候选的原生业务路径受候选节点现有 ACL 控制；制品初始化会真实执行。命令不发布清单别名，原客户端继续使用原地址。

后续组件启动或状态检查失败时，控制端按逆依赖顺序退休本次已收到创建回执的候选代次。退休失败会返回具体组件并保留其依赖。

在 Unix 控制器上，可在第一次执行前为这次发布建立一个私有持久目录，然后在每次重试时使用同一个目录。

集群命令 `deploy`、`stage`、`activate` 和 `retire` 要求清单不含 `[[mirrors]]`。这些命令尚不能协调镜像策略及其退休回执。控制器在打开发布日志前拒绝这样的清单。需要清单镜像的应用可使用本地 `run` 组装，不能通过删除策略来证明镜像已经部署。

```sh
mkdir -m 700 release-v2-journal
parrot-app stage --journal release-v2-journal --manifest application-v2.toml --config candidate-controller.toml --inventory candidate-nodes.toml
```

CLI 在发出远程请求前同步写入操作标识，并锁住目录中的锁文件。记录绑定清单、候选节点标识和放置元数据、控制器身份以及 mTLS 的 CA 材料。控制器中断、或创建 RPC 超时而结果未知时，保留目录并重跑同一条命令。节点用 `StageAttempt` 匹配操作标识及完整组件配置，已完成创建的候选可返回原代次。创建结果不确定时，控制器保留已经启动的依赖。其他发布应使用各自的目录。

全体候选确认完成后，记录保存每个组件的代次。重跑已完成的记录只查询并比对节点，组件消失或换代时返回错误。恢复进行中的记录要求节点仍保有其部署和运行状态。节点重启时，内存中的 actor 状态随之消失。跨控制器接管见下文的 Directory 发布流程。需要迁移文件型收件箱时，按[收件箱手册](../../docs/TRANSACTIONAL_INBOX.md)另行交接。

保留原始 `stage.json` 和 `stage.lock`。新建发布时 `generations` 显式为 `null`，全体确认后为完整的组件代次表。缺失该字段、组件名解码后重复、重复的发布源或嵌套路由键都会导致读取失败。请从同一发布的可信备份恢复。文件日志的单条记录读写上限均为 8 MiB。异步操作被取消时，已排队的文件写入仍可完成，目录锁会一直保留到写入任务结束。重试先读回记录。

在 Unix 上使用同一份发布记录激活清单接线。清单可以将一个源组件的别名接到另一节点的实例或其子 Actor。

文件日志和 Directory 日志都会核对已确认的代次表是否恰好覆盖清单组件。未确认的记录不能同时包含激活决定、激活序号或退休意图。待发布决定的源必须来自本清单，不能同时进入退休。存在序号时，序号必须为正，且与待发布决定 ID 的前八字节按大端解码后的值一致。早期无序号的文件日志仍按旧格式恢复。发现冲突后，保留现场并从同一次发布的可信副本恢复，切勿将代次表清空后重试。没有其他阶段信息的 `generations: null` 与正常首次部署无法区分，日志目录必须由受信任的控制器独占。

```sh
parrot-app activate --journal release-v2-journal --manifest application-v2.toml --config candidate-controller.toml --inventory candidate-nodes.toml
```

控制器按原发布操作标识只读检查候选，再核对所有已确认代次。它解析目标和源地址，在写入接线前再次核对各组件代次，完成后复查候选。缺席的组件须由操作员处理。同名重建的组件需要自己的发布记录。子 Actor 的业务地址保留该子实例的身份，子实例被替换时原引用失效。

成功时 stdout 的 `wiring` 行给出按 `组件名:/user/别名` 索引的 JSON 地址。每个地址绑定当时的目标。目标切换使这个绑定失效。另一个 JSON 行 `entrypoints` 仅列出源 Node 已确认支持的固定入口。需要跟随版本切换的业务客户端从这一行选择地址，调用 `ComponentAddress::connect` 一次，在同一源部署和物理连接存续期间复用句柄。旧 Node 返回的 `entrypoints` 可以为空。

控制器可以通过 `ComponentPeer::resolve_wire_target` 核对候选的配置、路径和来源权限，再对源调用 `reconcile_wiring` 一次替换整组托管别名。后续通过固定入口的调用使用新绑定。正在选择目标时遇到并发换版的调用可能返回目标缺席，已派发的调用仍可能完成。源组件退休并重建后，须重新取得入口。手工安装的 SDK 别名仅支持绑定到具体目标的地址。

普通 `deploy` 先在所有受影响的源节点预检，再逐节点发布。进入提交阶段之后发生断连或控制器退出，可能仍有节点服务旧接线。使用已确认候选和 `activate --journal` 可为跨节点的托管业务入口建立发布屏障。

1. 激活前，控制器核对每个参与节点支持屏障协议并通过预检，再将递增序号、发布操作 ID、参与源和具体接线的 SHA-256 写入原候选目录的 `stage.json`。摘要覆盖节点、源和目标实例的代次以及完整别名映射。节点记住本代组件上已处理的序号。已发布决定的重复暂停保持入口开放，更早的决定会被拒绝。
2. 源节点暂停这些组件的托管别名。全部节点确认暂停后，控制器逐节点提交整组接线并在该节点恢复接纳。暂停期间，固定入口及严格绑定地址的业务请求会返回 `ActorNotFound`。已通过接纳检查的调用可以继续完成。
3. 进程退出或回执丢失后，用原清单、配置、inventory 和日志目录重跑 `activate`。控制器再次解析目标并比对持久摘要，重新取得屏障，发布后复核候选和入口。成功后移除待完成决定。带有 `published activation wiring on` 的进度行只确认该节点，整个命令的成功退出才确认发布完成。恢复期间请保留已落盘的日志。

此流程要求一个控制器独占管理这些源和同一份私有日志。参与节点的屏障跟随内存中的组件代次。源或目标重建导致身份改变时，原决定可能无法继续，需要恢复对应实例或重新部署。直接访问业务实例、手工 SDK 别名和已经派发的业务工作各有自己的生命周期。多控制器选主和业务排空另行处理。

组件接受有序发布后，普通清单接线请求可以重试完全相同的绑定并取得原回执。要在这一组件代次中更换目标、增删托管别名或改用新连接，请继续执行有序激活。CLI 在各参与节点发布后，重新核对原决定和绑定回执。若已有更新的决定，CLI 报告冲突并保留待完成记录。运维人员应先核对当前负责的控制器和业务入口，再决定恢复哪份发布。逐节点复核期间，各节点仍可能在不同时间接受后续决定。

### 将固定入口切到另一次发布

在 Unix 控制器上，先用各自的清单、节点清单和私有日志目录执行 `stage --journal`。入口发布须已激活。候选若依赖自己的托管接线，先用候选的清单和日志完成其内部激活。在路由文件中列出要切换的入口别名及候选目标。文件路径相对于该路由文件。

```toml
manifest = "native.toml"
inventory = "native-inventory.toml"
journal = "native-journal"

[aliases]
"reader:/user/second" = "next-service:/user/next-service"
```

```sh
parrot-app activate --manifest active.toml --inventory active-nodes.toml --config both-controller.toml --journal active-journal --release-routes routes.toml
```

`both-controller.toml` 的具名种子覆盖两份节点清单的并集。两次发布使用同一控制器身份及 CA。命令锁住两份日志，核对已确认的组件代次，并以入口组件所在节点的身份要求目标允许业务接线。候选出现同名替代实例时，该命令会报错。路由文件中省略的别名按入口清单接线。服务程序可继续使用已获得的固定入口。

发布中断时，用同一份路由文件和日志重试。确认切换完成后，以下命令将入口恢复到原清单，使用仅覆盖入口发布节点的种子配置。

```sh
parrot-app activate --manifest active.toml --inventory active-nodes.toml --config active-controller.toml --journal active-journal
```

切换和回滚期间应保留两个发布及其组件。重新切入同一运行代次时，组件仍持有自身的业务状态。需要把新版的写入带回旧版时，须按业务契约完成状态迁移。直接访问目标实例的客户端须单独切换。多控制器选主、跨引擎网关部署和全局退休仍有各自的验收条件。

### 使用 Directory 恢复发布

在 Unix 控制器上，可以为一次发布指定 Directory 多数派日志。为每个候选版本分配一个持久的发布名，并在所有控制器上配置同一组经过 mTLS 认证的投票节点。例如，`orders-release.toml` 可以包含以下配置。

```toml
group = "production"
name = "orders-v2"
voters = ["tcp://dir-a@10.0.0.11:7001", "tcp://dir-b@10.0.0.12:7001", "tcp://dir-c@10.0.0.13:7001"]
```

让两个控制器各自使用独立身份和证书。Directory 投票节点和应用宿主均须授权这两个控制器。控制器配置的种子对应应用部署清单中的宿主，投票节点地址来自上述日志配置。两端须持有相同的应用清单、节点清单和 CA 材料。

```sh
parrot-app stage --manifest orders.toml --inventory nodes.toml --config controller-a.toml --directory-journal orders-release.toml
parrot-app activate --manifest orders.toml --inventory nodes.toml --config controller-b.toml --directory-journal orders-release.toml
```

当激活在部分节点已经发布后中断，备用控制器可运行同一条 `activate` 命令。取得新租约后，它从 Directory 读取候选代次和待完成的决定，用相同序号继续发布。发布完成前，使用该日志执行 `retire` 会失败。完成后，`retire` 先持久记录退休意图；后续可以重试退休，新的候选应使用新的发布名。

初次使用 `--release-routes` 切换到另一候选版本时，控制器读取路由文件、目标清单、节点清单和目标的本地 stage 日志。源发布使用 `--directory-journal` 时，它在向首个宿主预约发布前，把目标清单的规范 TOML、节点清单、目标候选操作标识、组件代次和别名映射连同决定写入一个 Directory 值。配置内容会保存在投票节点的持久日志中。

原控制器中断后，备用控制器使用相同的源清单、源节点清单和 Directory 发布名执行以下命令。它自己的 mTLS 配置须包括源宿主和决定中全部目标宿主的认证地址。

```sh
parrot-app activate --resume --manifest orders.toml --inventory nodes.toml --config controller-b.toml --directory-journal orders-release.toml
```

`--resume` 读取待处理决定，重新向宿主核对目标代次和接线路径，沿用原发布序号。备用控制器无需持有原路由文件或原控制器的目标文件日志。没有待处理决定时该命令会报错。完成后需要切回原清单时，使用普通 `activate` 和仅覆盖原清单的种子配置。升级前已持久化且仅含摘要的异构决定仍需原始路由输入。

Directory 单条值的容量为 4,096 字节。`stage` 会在创建组件前校验基础发布记录的最坏大小。含外部路由的决定在 `activate` 写入时检查完整记录的实际大小。超限时会在对宿主执行 hold 或 publish 前返回错误。

使用 Directory 日志时，每次取得发布领导权都会获得一个任期。每个 `Check`、`Hold`、`Publish`（含最终确认）之前，控制器先向目标宿主索取绑定本次候选及任期的一次性凭据。宿主从签发时开始用自己的单调时钟计时，有效期为 2 秒。控制器收到凭据后核对当前任期并确认还剩至少 2.1 秒租约，才会发出实际请求。宿主在接线记录锁内核对凭据和时限后才接受请求。若网络或调度延迟耗尽时限，使用同一发布日志重试即可。每个宿主最多保留 64 个待用凭据，重启后须重新申请。

这套时间约束使用现有租约选举的前提：参与者的单调时钟在暂停期间继续前进，速率误差在 ±1% 内。旧租约到期后，滞留的旧请求即使先于备用控制器的 `Hold` 到达，宿主也会拒绝。备用控制器使用相同发布决定重放 `Hold` 时会安装新任期，已发布的入口保持开放。文件日志沿用原管理命令。升级时先停止使用旧版控制器启动 Directory 发布，升级参与宿主和控制器，再从原日志恢复。仅支持任期号的旧控制器与新宿主无法一起完成 Directory 接线。

这些约束保护遵守租约协议的控制器之间的接线操作。跨节点退休时所有入口的共同封锁和业务排空仍需单独验收。

### 显式退休和换版

使用正在运行的旧清单执行以下命令。它会停止这份清单中匹配的所有组件。随后可使用新清单运行 `deploy`。两个命令之间存在服务中断，适用于允许停机换版的环境。

```sh
parrot-app retire --manifest application-v1.toml --config controller.toml --inventory nodes.toml
parrot-app deploy --manifest application-v2.toml --config controller.toml --inventory nodes.toml
```

控制端先向每台标准 Node 核对组件名、版本、制品、实例策略与配置字节，取得当时的部署代次和剩余实例数。任一目标失联、载荷不符或出现双重归属时，预检失败。对于多组件清单，控制端先让每个参与代次封锁业务别名转发。实例报告 `forwarding_sealed` 时，来自新别名请求的转发已关闭；已发出的转发仍可以到达目标。随后控制端逐一等待所有参与方的转发完成回执，并核对代次和实例数。等待超时或结果不明时，此次命令在停止第一个实例之前失败。工作完成后可以重试。同一连接上的迟到回执仍可生效。已协商逐调用回执的宿主还能通过已重建的直接 mTLS 连接核对原业务。

收齐转发回执后，对于多组件清单或多实例组件，控制端先逐个请求 `SealRoots`，再逐个请求 `WaitRoots`。前者按原根的 death-watch 和父子登记关系封锁动态及静态类型通道，后者等待根和每个已登记后代的 worker 处理回执。任一参与者超时，控制端在停止首个实例之前返回错误。已封锁的通道继续拒绝通过直接路径、代次地址及提前取得的本地引用提交的新业务。排除阻塞后可按原清单和发布日志重试。

收齐全部根回执后，控制端按依赖逆序退休。Node 再次核对原代次和实际停止结果。多组件或多实例清单需要每个宿主支持两个准备阶段。滚动升级时先升级宿主。Thread 原生引用按 death-watch 标识定位实际运行的根实例。同一逻辑实例的监督替换邮箱继承业务封锁，同路径独立创建的实例使用自己的封锁状态。静态类型 worker 在正在执行的 handler 返回、已入队业务处理完毕后确认排空。准备期间换代时，可在新代稳定后重试。

自定义组件可通过 `ActorRef::business_drain` 提供当前逻辑实例的 `BusinessDrain`。每个独立实例创建一个句柄，所有业务入口和后代共享。消息入队前用 `admit()` 取得回执，将回执随消息移交给 worker。处理结束或确认消息未发布时调用 `complete()`。调用方超时只结束等回复的操作。worker 丢弃尚未完成的回执会使该实例的排空返回结果未知。Node 在部署时保存句柄，重试仍针对原实例。缺少此能力且不能定位原生 worker 时，按部署代次退休会保留实例，单实例清单也遵循这一条件。

CLI 给每个组件 5 秒排空，包括等待变更锁的时间。任一组件部分完成时进程返回错误，后续依赖仍保留。排除阻塞后重新运行命令会重新检查整个清单。已缺席的组件跳过，仍存在且匹配的代次按剩余实例继续。**不带 `--journal` 的退休命令会重新选择执行时匹配的代次**，操作期间须由同一个控制器独占清单内的名字。普通根据路径构造的远程业务引用仍会解析到该路径的新实例。跨节点接线需单独绑定业务引用的代次。

如果这批组件通过 `stage --journal` 创建并确认，请在 Unix 控制器上使用同一个发布目录、清单、控制器身份和节点清单执行退休和重试。

```sh
parrot-app retire --journal release-v2-journal --manifest application-v2.toml --config candidate-controller.toml --inventory candidate-nodes.toml
```

命令先核对原发布记录、全部组件名和各节点上仍存在的部署代次。任一代次已更换时，预检返回错误，并保留所有组件。预检完成后的竞争由 Node 在退休每个组件时再次检查代次。部分已退时可继续收尾，全部已退时可重复执行。返回成功前控制器逐节点复查清单内组件均已缺席。各节点的观察发生在不同时间，其他控制器仍可能在已经检查过的节点创建组件。

使用文件或 Directory 日志时，退休前还会逐一检查候选的发布操作标识。正常运行的实例使用只读 `StageAttempt`。对已经停止接纳或仅剩部分成员的组件，新控制器还需要 Node 支持只读 `InspectRetirementOwner`（Admin V2 追加编号 22）。该命令核对发布标识、组件名和代次，控制器还要核对剩余成员数。任何组件无法确认时，本轮不会启动退休屏障。滚动升级应先升级 Node，再切换控制器，保留迁移和排空所需的实例状态。不要通过去掉日志参数绕过失败的归属检查。

发布中断且日志留有待完成的激活决定时，先用原路由与日志重试 `activate`，确认完成后再执行 `retire`。带该日志的退休命令会在连接节点前拒绝执行。独立控制器按清单退休时，也会在停止第一个组件前逐个检查接线屏障。当前 Node 在同一把锁内检查本组件的屏障并关闭转发入口，因此已经取得的 SDK 退休回执也要接受执行时的检查。

滚动升级时，节点须运行含此检查的版本才会报告并执行屏障约束。已公开入口的节点可能先于其他节点解除本地屏障。直接管理操作、跨节点并发修改和发布控制器的选主仍须分别协调。

### 按代次访问远端实例

操作员可以在一个直接的 mTLS 连接上调用 `ComponentPeer::resolve_instance`，提供完整的 `ComponentDeploy` 和实例的具体路径。标准 Node 核对已提交的配置、制品、实例策略和版本，检查原实例存活，再核对登记中的代次和引用。池组件须指定实际成员路径，例如 `/user/counter-1`。此接口要求对端支持 `ResolveComponentInstance`。

```rust,ignore
let peer = controller.component_peer("worker-a.test")?;
let address = peer.resolve_instance(expected, "/user/counter").await?;
let target = address.connect(&business_client)?;
let reply = target.ask(message, std::time::Duration::from_secs(3)).await?;
```

操作员可将 `ComponentAddress` 交给业务客户端。业务调用走该客户端的 mTLS 直连，并按其身份和真实 actor 路径执行访问控制。每次 ASK 和带完成回执的 TELL 都检查部署代次，在 Node 的登记锁内取得实际实例引用。旧地址在同名重建后失效，需要重新解析地址。连接关闭后，原句柄也会失效；即使收到超时或断连错误，已经发出的业务仍可能执行。

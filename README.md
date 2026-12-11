# Kubernetes CRD Conversion Webhook Validator

纯 Python 标准库实现的 Kubernetes CRD 多版本转换一致性验证器。它在进程内确定性模拟多个 served version 同时启停、ConversionWebhook 证书轮换、两个 webhook 副本的 schema/cache 分歧、CRD storage version 迁移、分页快照、watch、RV CAS、转换失败和内存压力，并提供一套 fail-closed 的安全协调器与故意保留缺陷的朴素对照系统。

本项目不连接真实 Kubernetes、API Server、etcd、TLS 证书服务或网络；不调用 `kubectl`，不安装第三方依赖。所有时间都是可注入的逻辑毫秒，场景可重复运行。完整检查会生成：

- `artifacts/acceptance-summary.json`：CI 友好的闸门摘要。
- `artifacts/crd-conversion-report.json`：32 个验收闸门、49 项 canonical 检查、7 项版本切换检查、1200 次 SLO 战役、200 次并发写入、朴素事故和内存压力的完整证据。

## 最近一次验证结果

在当前环境 `Python 3.14.4` 下执行 `./run_checks.sh` 的确定性结果：

- `compileall` 通过。
- `37/37` 个 `unittest` 用例通过。
- 验收闸门 `32/32` 通过，`verdict=PASS`。
- Canonical 安全剧本 `49/49` 项检查通过；额外的同时启停/证书切换剧本 `7/7` 通过。
- `1200/1200` 个合法战役写入最终成功，成功率 `1.000000`，高于 `99.9%` 门槛；列出的 1200 个对象 schema 类型错误为 `0`。
- 证书/缓存轮换后的逻辑收敛时间为 `250ms`，低于 `2000ms` 截止线。
- 200 次 8 线程并发写入得到 200 个唯一单调 `resourceVersion`。
- 朴素负面对照稳定复现 23 条违规，包括默认值/nullable/status/未知字段丢失、6 次副本类型分歧、3 个混 schema 分页、1 次批次半持久化、1 次 RV 倒退和 2 次 watch schema 来回变化。

这些数字来自离线确定性状态机；它们用于回归协议和资源边界，不替代真实 Kubernetes、TLS、etcd 或压测。

## 快速运行

要求 Python 3.10+；开发环境为 Python 3.14，仅使用标准库。

```bash
# 编译、37 个单元测试、32 个验收闸门并写入 artifacts/
./run_checks.sh

# 只运行单元测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行完整验收
python3 run_validator.py acceptance --artifacts-dir artifacts

# 运行单个确定性剧本
python3 run_validator.py run --scenario canonical
python3 run_validator.py run --scenario naive
python3 run_validator.py run --scenario campaign --load 1200
python3 run_validator.py run --scenario concurrency
python3 run_validator.py run --scenario pressure

# 最小可运行示例
python3 examples/quickstart.py

# 也可以使用模块入口
python3 -m crd_conversion_validator acceptance
```

`acceptance` 全部闸门通过时退出码为 `0`，否则为 `1`。`examples/quickstart.py` 展示安全剧本和朴素对照；朴素系统检出违规是预期行为，quickstart 本身在安全剧本通过时返回 `0`。

## 题面故障与防护映射

| 题面故障 | 安全实现的处理 | 对应测试/闸门 |
| --- | --- | --- |
| 旧版本转换后读回丢失 default | 每个 `VersionSchema` 声明默认值；转换时先应用源版本默认值，再经 hub 映射和目标版本默认化；round-trip 后仍保留有效值 | `test_alpha_defaults_null_unknown_and_status_roundtrip`、`default-replicas-materialized-and-retained` |
| nullable 被当成缺失或被强转 | `FieldSpec.nullable` 显式区分“字段缺失”和 JSON `null`；非 nullable 收到 `null` 直接 `SCHEMA_CONFLICT` | `test_nonnullable_null_is_rejected`、`explicit-nullable-preserved` |
| status 子资源丢失或混入 spec | `spec` 与 `status` 分路径转换、校验和发布事件；status 重命名映射独立声明 | `status-subresource-preserved`、`beta-rename-status-roundtrip` |
| 未知字段丢失 | 默认 `unknown_policy="preserve"`，递归保留任意未知叶子及其嵌套结构；`prune` 策略只在显式声明时裁剪并记录路径 | `test_preserve_policy_keeps_unknown`、`test_prune_policy_explicitly_drops_unknown` |
| 两个 webhook 副本返回不同类型 | 副本使用同一 `SchemaRegistry` 和 epoch；路由逐副本检查证书、健康和 schema epoch；每个成功响应还要做语义 round-trip 裁决，失败则换副本或明确失败 | `test_stale_replica_is_skipped_in_favor_of_current`、`safe-fault-stale_routing` |
| 证书轮换期间旧副本不可信 | `CertificateTrustStore` 校验指纹、生效/过期窗口；滚动调度在逻辑时间切换证书和 schema epoch；不健康/未信任副本被排除 | `test_trust_store_validates_fingerprint_and_window`、`safe-fault-certificate_failure`、`cert-rotation-convergence-2s` |
| served version 同时启停 | 每次 CRD 更新递增 schema epoch；未 serve 的版本在写/读入口返回 `VERSION_NOT_SERVED`；专项剧本验证停止 alpha、启用 v1、再停止 beta | `run_version_toggle_scenario`、`simultaneous-served-version-toggle` |
| stored version 更新后 list 混入旧 schema | 存储记录保留 `encoding_version`；读取统一经 hub/目标版本转换；分页游标固定 RV、schema epoch 和创建时的记录快照 | `test_pagination_uses_snapshot_schema_and_single_rv`、`pagination-pages-use-one-schema` |
| 分页跨 schema 更新 | 游标绑定 CRD/版本/epoch；epoch 变化后旧 token 返回 `LIST_CURSOR_EXPIRED`，客户端必须从第一页重启，而不是拼接不同 schema | `test_cursor_expires_after_schema_epoch_change` |
| 转换失败后部分对象已持久化 | 单对象先完成转换和 round-trip 校验再提交；批量请求先转换全部候选，再在存储临界区一次性 CAS/提交，任一失败不写任何对象 | `test_batch_failure_is_atomic`、`safe-fault-atomic_batch` |
| Webhook 不可用却返回成功 | 所有副本失败时保留稳定错误码（如 `CONVERSION_WEBHOOK_UNAVAILABLE`/`WEBHOOK_CERTIFICATE_INVALID`），写路径不触碰存储 | `test_all_replicas_unhealthy_raises_explicit_error`、`safe-fault-webhook_outage` |
| 旧请求 RV 倒退覆盖新状态 | 存储全局 RV 单调递增；`expected_rv` 与当前记录 RV 比较，不匹配抛 `STALE_RESOURCE_VERSION`，失败不递增 RV、不修改对象 | `test_stale_rv_is_rejected_and_does_not_advance`、`stale-resource-version-rejected` |
| watch 看到对象在版本间来回变化 | 只发布已提交且 RV 单调的事件；watch 队列固定上限，溢出显式 `WATCH_BUFFER_OVERFLOW`；事件按订阅目标版本确定性转换 | `test_watch_receives_monotonic_events`、`watch-order-and-cas`、`memory-pressure-caps` |
| 故障影响未受影响 CRD | 所有 registry、存储键、watch hub、游标和失败记录按 `crd_id` 隔离；`Backup` CRD 在 Widget 升级/迁移/故障期间读写正常且未触碰对象签名不变 | `test_unaffected_crd_remains_usable`、`unaffected-crd-isolated` |
| 内存无限增长 | 转换 inflight、版本计划缓存、失败对象、list 游标、事件环、watch 订阅和每 watch 队列都有条目数/字节预算 | `test_foundation.py`、`test_memory_pressure_caps`、`all-bounded-structures-within-budgets` |

## 核心不变量

1. **同一业务身份。** `metadata.name`、`namespace`、`uid` 以及 labels/annotations/ownerReferences 等 metadata 在转换中原样保留；服务端只在提交时设置或更新 `resourceVersion`。
2. **同一语义。** 任意版本 `A -> hub v1 -> B` 后，将原对象和 round-trip 对象都归一到 hub，深层 JSON 必须相等。
3. **默认值和 nullable 是 schema 语义。** 缺失字段可按 schema 补默认值；显式 `null` 与缺失不同；类型不兼容是硬冲突，不做隐式字符串化。
4. **status 是独立子资源。** 转换映射覆盖 `status.*`，不会把 status 合并进 spec，也不会在写 spec 时丢弃 status。
5. **未知字段策略显式。** preserve 模式递归保留；prune 模式只裁剪 schema 明确允许裁剪的未知路径并记录。
6. **写入原子性。** 转换、语义校验、容量预检全部发生在持久化之前；批量写入先准备全部候选，再由 `MemoryStorage.commit_batch` 在同一把锁内完成 CAS 和提交。
7. **RV 单调且 CAS 栅栏有效。** 每次成功提交递增全局 RV；旧 `expected_rv`、旧 UID 或旧副本缓存不能覆盖新状态。
8. **读路径一致。** direct get、list 分页和 watch 都使用同一个 `SchemaRegistry`/`Converter` 和路由裁决；分页快照固定 RV 与 schema epoch。
9. **失败显式且 fail-closed。** Webhook 不可用、证书不受信、schema 冲突、容量超限、watch 溢出或游标过期都返回稳定错误码；安全路径不会用旧副本结果继续覆盖。
10. **收敛有界。** 逻辑时钟按 250ms tick 推进证书/缓存滚动；验收要求所有副本和读取视图在 2000ms 内收敛。
11. **资源有硬上限。** 所有可能随请求/事件增长的结构使用 `BoundedMap`、`BoundedLRU`、`BoundedRing` 或 `BoundedQueue`，并统计条目数和估算字节数。
12. **故障隔离。** CRD 级注册表、存储键、watch 订阅、游标和失败对象互不串扰；未参与升级的 CRD 保持正常读写。

## 目录结构

```text
crd_conversion_validator/
  config.py          # ResourceLimits、2000ms 收敛截止线、99.9% SLO 和战役负载
  errors.py          # 稳定错误码和 HTTP 风格状态
  bounded.py         # BoundedMap/LRU/Ring/Queue 与 JSON 字节记账
  clock.py           # 确定性逻辑时钟
  schema.py          # FieldSpec/VersionSchema/CRDDefinition、路径转换、默认值/nullable/未知字段、默认 CRD
  webhook.py         # 证书信任、WebhookReplica/Fleet、VersionCache、ConversionRouter 和 round-trip 裁决
  storage.py         # 事务化 MemoryStorage、单调 RV、CAS、批量提交、tombstone
  watch.py           # WatchHub、有界 WatchSubscription/Queue/Event
  server.py          # CRDAPIServer：写入/批量/get/list 分页/watch/迁移/收敛/内存统计
  naive.py           # 故意有缺陷的双副本、丢字段、混分页、半提交和 RV 倒退对照
  scenarios.py       # canonical、版本切换、SLO 战役、并发、内存压力和快速构造器
  acceptance.py      # 32 个验收闸门和 JSON 报告
  cli.py             # acceptance/run/pressure 命令
  __main__.py        # python -m 入口
run_validator.py     # 根 CLI 包装
run_checks.sh        # compileall + unittest + acceptance
examples/quickstart.py
tests/               # 37 个 unittest
artifacts/           # 验收摘要和完整 JSON 报告
pyproject.toml       # 零运行时依赖
```

## 编程接口示例

```python
from crd_conversion_validator.scenarios import build_safe_server, widget_object

server = build_safe_server()  # 注册 Widget/Backup/TrimmedWidget，并安装两个健康 webhook 副本
crd_id = "widgets.example.com"

written = server.write_object(
    crd_id,
    widget_object("v1alpha1", "demo", index=0, namespace="default"),
    requested_version="v1alpha1",
)

current_v1 = server.get(crd_id, "demo", "default", version="v1")
page = server.list(crd_id, version="v1", limit=10)

watch_id = server.watch(crd_id, version="v1")
# 执行写入后：
events = server.poll_watch(watch_id)

report = server.migrate_storage(crd_id, "v1")
convergence = server.wait_for_convergence(crd_id, deadline_ms=2000, tick_ms=250)
```

`build_safe_server()` 使用默认 `ResourceLimits` 和逻辑时钟；测试和压力剧本可注入更小上限。所有对象都是普通 JSON 字典，便于检查和构造故障轨迹。

## 内存上限

| 结构 | 默认条目上限 | 默认字节上限 | 溢出策略 |
| --- | ---: | ---: | --- |
| In-flight conversion requests | 1024 | 8 MiB 合计 | 满员拒绝新请求并计数 |
| Version conversion plan cache | 64 | 4 MiB | LRU 淘汰最久未用计划 |
| Failed conversion/migration objects | 512 | 2 MiB | 有界 Map 淘汰最旧记录并记录 `evicted` |
| List pagination cursors | 32 | 4 MiB | LRU 淘汰；旧 token 显式过期 |
| Watch subscribers | 128 | — | 新订阅返回容量错误 |
| Per-watch pending events | 1024 | 4 MiB | 队列拒绝新事件并将订阅标记 overflow，轮询时明确报错 |
| Conversion/server event rings | 4096 | 8 MiB | Ring 淘汰最旧事件 |
| Batch objects | 256 | — | 超过批次上限拒绝 |
| Single JSON object | — | 256 KiB | 转换前拒绝 |

字节估算使用规范化 JSON UTF-8 长度加固定开销；压力测试通过小上限真实触发淘汰、容量拒绝和 watch overflow。

## 验收报告字段

- `artifacts/acceptance-summary.json`：`verdict`、闸门通过数、canonical 检查数、naive 违规数、战役成功率和并发数。
- `artifacts/crd-conversion-report.json`：每个闸门的 `expected/observed`，以及 canonical、version toggle、naive、campaign、concurrency、pressure 的完整结果和资源统计。

若在资源繁忙的机器上运行，定时收敛阈值仍使用确定性逻辑时钟而不是真实睡眠，因此不会因 CPU 调度产生 flake；SLO 数值来自固定种子和固定故障注入序列。

## 范围说明

该项目是一致性验证器和可执行规格，不是可直接部署到集群的 ConversionWebhook Service。它没有实现真实 HTTP/TLS server、Kubernetes API 认证、etcd 持久化或真实证书链；这些边界由确定性模型和稳定错误码覆盖。若要迁移到真实 Kubernetes，应把 `ConversionRouter` 之后的内存转换替换为真实 webhook HTTP 调用，把 `MemoryStorage` 替换为 API Server/etcd 事务，并保留这里的 schema 裁决、RV 栅栏、分页快照、watch 队列和有界预算语义。

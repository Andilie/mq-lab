# mq-lab

次世代消息系统的**工程实验室**：设计文档 + 可复跑的基准。

这里不是产品代码，是**判断的依据**。每一条架构决策都对应一组可复跑的测量，而不是一句"我觉得"。

## 目录

```
docs/          设计文档与测试报告（语言无关）
src/dotnet/    .NET 主线：global.json + Directory.Build.props + mq-lab.slnx 只作用于本子树
  benchmark/   性能基准，按层次分工程（总入口见其 README.md）
    bench/     子系统与复制语义（8 套件，CI 主入口）
    storebench/ 存储引擎层（Segment / FASTER / Tsavorite / Surgewave / FasterKV）
  raftbench/   元数据层（Kommander，G-M1 落点）
results/       基准产物（整体 gitignore）+ index.md 自动索引；新运行自动落 results/<runId>
experiments/   归档实验，按语言分：dotnet/（17 个工程），不进 solution、不进门禁
thirdparty/    vendored 源码（不受我们的构建配置影响）
.github/       CI 工作流
```

顶层只有 7 个目录。`results/` 整体不入库——产物随用随生成，文档引用 run_id。

**结果溯源**：不传 `--out` 时自动写 `results/<UTC时间>-<git短sha>/`，`bench.json` 内含 `provenance`（完整 git sha、工作树是否 dirty、命令行、全部配置），`bench.txt` 头部同样打印；每次运行自动在 `results/index.md` 顶部追加一行。历史 22 次运行是补录（当时未记录 git sha，索引里标"未知"），git sha 无法追溯。

## 跑基准

```bash
dotnet run -c Release --project src/dotnet/benchmark/bench -- --rounds 3 --data ./bench-data --out results/bench-results
```

| 参数 | 说明 |
|---|---|
| `--rounds N` | 轮次，跨轮次取中位数（默认 3） |
| `--out DIR` | 输出目录（默认 `results/bench-results`） |
| `--baseline FILE` | 与上次 `bench.json` 比对，p50 涨幅 >25% 时退出码为 1 |
| `--suites LIST` | 只跑指定套件，逗号分隔（默认 `all`） |
| `--data DIR` | 临时数据目录（默认在程序目录下） |

> **`--data` 必须放在数据盘。** 默认位置在 `bin/` 下，如果代码在系统盘，所有日志文件、映射文件、fsync 都会落在系统盘上——实测 fsync 会被放大 1.4 倍。跑完请看一眼表头的 `data:` 那一行。

输出 `bench.json`（含 OS / 架构 / 核数 / 运行时 / 时间戳）与 `bench.txt`（人读摘要）。

**八组套件**

| 套件 | 测什么 | 大致耗时 |
|---|---|---|
| `pool` | 缓冲区租用与每批分配的真实成本（含 GC 次数） | 快 |
| `pipe` | `System.IO.Pipelines` vs `ReadExactlyAsync`，两种负载 | 快 |
| `index` | `Dictionary` / `FrozenDictionary` / 有序数组：查找、构建、快照复制 | 中 |
| `quorum` | 复制提交语义：页缓存 ack vs fsync 后 ack，三档批大小 | 中 |
| `pipeline` | 复制 pipelining：不同在途窗口的吞吐与延迟 | 中 |
| `transport` | 单批成本分解：leader CPU / 网络 / follower 落盘 | 中 |
| `mmap` | 内存映射直读日志区 vs 临时缓冲 + 单次 `write` | 中 |
| `sendfile` | 读路径：`Read+Send` vs `TransmitFile` / `sendfile(2)`，含 `bytesPerSend` 扫描 | 快 |

只跑关心的：

```bash
dotnet run -c Release --project src/dotnet/benchmark/bench -- --suites quorum,index --rounds 3
```

### CI

三个工作流，职责分离：

| 工作流 | 触发 | 做什么 |
|---|---|---|
| `ci.yml` | push / PR（源码或工作流变更） | 编译 `mq-lab.slnx` + 15 个归档工程，**不跑基准** |
| `bench.yml` | push / PR（`src/dotnet/benchmark/**`）+ 手动 | `bench` 全平台 3 轮；`pool` fast gate 5 轮（PR 门禁） |
| `bench-continuous.yml` | main push + 每日定时 + 手动 | 全量 `bench`，产物上传 artifact（含 provenance），累积趋势 |

手动跑指定套件：Actions → bench → Run workflow → 填 `suites`（如 `quorum,index`）。

> **CI 数字只作回归与趋势，不作可引用的绝对值**：共享 runner 硬件不固定（同一配置本地跨运行就能摆动 2.5×）。可引用的绝对值只在本地固定 G 盘 NVMe 上产出。CI 产物以 artifact 形式保留 90 天，绑定 commit。

## 基准纪律

三条，违反任何一条，那个数字作废：

1. **每个变体做的事，字节数必须相同。** 只碰 1 个字节的对照组不是对照。
2. **计入计时窗口的准备工作，必须相同。** 建映射、预触碰、建文件，要么都算，要么都不算。
3. **跨系统对比必须同机、同客户端、同 acks，并公开原始数据。**

这三条是从四次踩坑里换来的：

| 错误 | 偏差 |
|---|---|
| follower 数据写进系统盘 | fsync 成本被放大 3–5 倍 |
| 等两个 ack 却标成"多数派" | 测的是 max 而非 quorum |
| 基准只碰 1 个字节 | 两侧工作量不同，偏向池化 |
| 计时窗口包含建映射与预触碰 | mmap 的吞吐与 CPU 被污染 |

共同点：**测了"那个 API 调用"，而不是"那件工作"。**

## 已确立的结论

| 结论 | 依据 |
|---|---|
| ack 等副本、不等 fsync | 页缓存 ack vs 落盘 ack：512KB 735 vs 1,944 µs；16KB 96 vs 758 µs；1KB 96 到 730 µs（7.6×） |
| **禁止**每批 `new byte[]` | 比池化慢 12.7 倍（231.9 vs 18.2 µs），每 7 批一次 Gen2，p99 可达 13.8 ms |
| 热路径缓冲用 `ArrayPool<byte>.Shared` | 0 B/op，512 KB 与 8 MB 都精确复用 |
| **成本分解随平台变，别把百分比写进设计** | 网络 40–73%、落盘 20–44%、CPU 8–15%（Linux vs Windows） |
| **读路径用 `TransmitFile` / `sendfile(2)`** | p50 快 14–34%（365 vs 392 µs）；`bytesPerSend` 必须 ≥256K，传 0 慢 3.1 倍 |
| **TLS 连接上零拷贝不可用** | 加密在用户态；实测 0.29× 吞吐。kTLS 收益仅 7%（论文），且 .NET 的 `SslStream` 不暴露密钥，不做 |
| 同步 `sendfile` 优于异步提交 | `SendPacketsAsync`（BCL/IOCP）慢 32%（483 vs 365 µs），但方差更小；只有 L/XL 档才值得用它换"不阻塞线程" |
| **吞吐由批大小决定，不由并发度** | 16KB 批 × 窗口 1 = **133,890 msg/s / p99 240 µs**；1KB 单条 × 窗口 256 = 26,127 / 9,527 µs |
| 复制 pipelining 取窗口 4，**不超过 16** | 1KB +1.8×、16KB +1.7×，p99 < 400 µs；窗口 64 的跨轮范围跨度 13 倍，窗口 256 达 70 倍 |
| 复制"并行发送"的收益**未证实** | 两次运行都只有 1–5%，早期报的 20% 不可复现 |
| Pipe 大批在 Linux 上不吃亏 | Windows −27%，Linux +5%；小帧两平台都 +4× |
| **否决** mmap 直读日志区 | 缺页税：Windows 净亏 47%，Linux 净亏 13% |
| 索引全内存足够 | 100 万条查找 0.3–0.6 µs，快照替换 3–5 ms；重建才是分水岭（数组 3 ms vs Dictionary 15 ms vs Frozen 40 ms） |
| 三方存储对照：16KB 批自研 114 万条/s，FASTER 52–120 万（自身摆动 2.3×），Surgewave 18.6 万 | 256KB 以上自研 220–260 万，领先 FASTER 1.6–1.9×；Surgewave 慢在引擎内建、不可配置的 fsync |
| TsavoriteLog 41–51 万条/s，比 FASTER 低 2.4–3×；**Garnet 官方 AOF 配置（每 op 提交）是最慢一档** | 改 `--aof-commit-freq` 比调页大小重要；`Tsavorite.core.dll` 随 `Microsoft.Garnet` 包发布，无需 vendor |
| **开源日志引擎的持续吞吐不可承诺** | 同配置跨运行：FASTER 52–129 万（6 次）、Tsavorite 42–119 万（4 次），摆动 2.5–2.8×；自研段 99–115 万（1.16×）。单次跑分的倍数结论一律作废 |
| **日志句柄禁用 `FileOptions.Asynchronous`** | 同步 `RandomAccess.Write` 走异步句柄，16KB 每次多 9.3 µs（2.35×）、1MB 每次多 112 µs |
| 控制面用 DotNext，数据面自研 ISR | 见架构文档 |

完整数据与推导：`docs/performance-report-2026-12-06.md`

## 文档索引

| 文档 | 内容 |
|---|---|
| `docs/next-gen-mq-plan-v0.1.md` | 定位、技术赌注、四道 Gate、竞争战略 |
| `docs/architecture-v0.1.md` | 三种部署形态、五层模块、读写路径、故障矩阵 |
| `docs/segment-format-v1.md` | 段文件字节级格式、崩溃恢复算法 |
| `docs/dst-harness-design.md` | **Gate 1**：DST harness 设计（确定性机制、14 注入点、seed 覆盖、恢复断言、与 kill -9 分工、MVP、4 项待拍板） |
| `docs/kafka-api-whitelist.md` | **Gate 0 产出**：11 API 白名单（含版本/用途/停止条件），11 vs 12 差异，KIP-848 边界 |
| `docs/kafka-wire-spike.md` | **Gate 0 验证**：真实 Kafka 客户端 produce→fetch 闭环跑通，六个协议 schema 坑，差分测试骨架 |
| `docs/kafka-protocol-perf.md` | KafkaProtocol 微基准（**直接链接 spike 真实源码**）：零拷贝 parse ~76–80 ns/128 B 与 payload 无关；存前拷一次在 16 KB 时慢 **19.1×**、多分配 129 倍 |
| `docs/bounds-check-strategies.md` | **一页**：Reader 边界检查四策略对比（双重检查 / 缓存 span / 显式 Ensure / Unsafe），已采纳缓存 span 省 29% |
| `docs/benchmark-report.md` | **30 轮全量基准报告（权威版）**：七套件、稳定性分级、决策表、6 次结论修正 |
| `docs/performance-report-2026-12-06.md` | 早期的四组实测（历史，结论以 `benchmark-report.md` 为准） |
| `docs/memory-pool-bench.md` | 缓冲区与内存池 |
| `docs/replication-bench.md` | 复制提交延迟 + 传输成本分解 |
| `docs/pipe-bench.md` | Pipe 收包路径 |
| `docs/mmap-bench.md` | mmap 直读日志区 |
| `docs/index-bench.md` | 索引结构选型（数组 / Dictionary / Frozen / Bf-Tree） |
| `docs/file-io-guide.md` | .NET 10 文件写入写法对照（`RandomAccess` / `FileStream` / 异步 / scatter） |
| `docs/sendfile-bench.md` | 读路径零拷贝（`sendfile` / `TransmitFile` / `bytesPerSend`） |
| `docs/raft-bench.md` | Raft 单组提交延迟（Kommander）：往返 645 µs，大消息有效带宽仅 116 MB/s |
| `docs/bf-tree-validation.md` | Bf-Tree 稳定性验证（否决） |
| `docs/storebench.md` | 是否继续自研数据面：自研段 vs FASTER Log / FasterKV（含提交语义与 ZLogger 旁支） |
| `docs/storage-3way-bench.md` | **三方存储引擎对照（补测）**：自研段 / FASTER Log / Surgewave，批大小扫描、p50 兑现率、读路径、恢复 |
| `docs/tsavorite-log.md` | Tsavorite 里也有 Log（Garnet AOF 在用）+ **同口径跑分与 Garnet 官方 AOF 配置**，为什么仍不直接当数据面 |

## 历史工程

一次性验证工程已全部收进 `experiments/dotnet/`，逐项状态（内容 / 被谁取代 / 文档依据）见 `experiments/README.md`。它们保留源码供追溯，不进 `src/dotnet/mq-lab.slnx`、不参与 CI 门禁。

## 当前阶段

**Gate 0 — 技术选型验证。** 已完成：存储路径、索引结构、传输模型、内存池、复制语义。

下一步：段格式的崩溃恢复实现与 kill -9 验收。

## 边界

- 全部实测建立在 **Windows / NTFS** 上。Linux 由 CI 覆盖，结论以 CI 为准。
- 单次运行只可信横向比较。绝对值看量级，不要跨机器比。
- 合成负载，不是真实业务 trace。

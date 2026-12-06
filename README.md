# mq-lab

次世代消息系统的**工程实验室**：设计文档 + 可复跑的基准。

这里不是产品代码，是**判断的依据**。每一条架构决策都对应一组可复跑的测量，而不是一句"我觉得"。

## 目录

```
bench/      六套件基准（CI 跑这个）
docs/       设计文档与测试报告
.github/    CI 工作流
```

`bench/` 之外的目录是一次性实验，保留是为了让文档里引用的数字可追溯：

| 目录 | 内容 | 是否已被 `bench/` 覆盖 |
|---|---|---|
| `bench-fsync/` | 批大小 × fsync 策略 | 部分（transport 的 M1） |
| `bench-gc/` | group commit（4 writer） | 否 |
| `quorumfloor/` | quorum 提交下界 | ✅ `quorum` |
| `transportbench/` | 传输成本分解 | ✅ `transport` |
| `poolbench/` | 内存池对比 | ✅ `pool` |
| `pipebench/` | Pipe vs ReadExactly | ✅ `pipe` |
| `mmapbench/` | mmap 直读日志区 | ✅ `mmap` |
| `idxbench/` … `idxbench5/` | 索引结构五轮迭代 | 部分（`index`） |
| `bfbench/` | Bf-Tree 稳定性验证 | 否（结论是否决） |

## 跑基准

```bash
dotnet run -c Release --project bench -- --rounds 3 --data ./bench-data --out bench-results
```

| 参数 | 说明 |
|---|---|
| `--rounds N` | 轮次，跨轮次取中位数（默认 3） |
| `--out DIR` | 输出目录（默认 `bench-results`） |
| `--baseline FILE` | 与上次 `bench.json` 比对，p50 涨幅 >25% 时退出码为 1 |
| `--suites LIST` | 只跑指定套件，逗号分隔（默认 `all`） |
| `--data DIR` | 临时数据目录（默认在程序目录下） |

> **`--data` 必须放在数据盘。** 默认位置在 `bin/` 下，如果代码在系统盘，所有日志文件、映射文件、fsync 都会落在系统盘上——实测 fsync 会被放大 1.4 倍。跑完请看一眼表头的 `data:` 那一行。

输出 `bench.json`（含 OS / 架构 / 核数 / 运行时 / 时间戳）与 `bench.txt`（人读摘要）。

**六组套件**

| 套件 | 测什么 | 大致耗时 |
|---|---|---|
| `pool` | 缓冲区租用与每批分配的真实成本（含 GC 次数） | 快 |
| `pipe` | `System.IO.Pipelines` vs `ReadExactlyAsync`，两种负载 | 快 |
| `index` | `Dictionary` / `FrozenDictionary` / 有序数组：查找、构建、快照复制 | 中 |
| `quorum` | 复制提交语义：页缓存 ack vs fsync 后 ack | 中 |
| `transport` | 单批成本分解：leader CPU / 网络 / follower 落盘 | 中 |
| `mmap` | 内存映射直读日志区 vs 临时缓冲 + 单次 `write` | 中 |

只跑关心的：

```bash
dotnet run -c Release --project bench -- --suites quorum,index --rounds 3
```

### CI

推送到 `main`（改动 `bench/**` 或工作流本身）会触发 `.github/workflows/bench.yml`：

- **`bench`**：`ubuntu-latest` 与 `windows-latest` 并行，跑 `--suites all`，3 轮，产物上传为 artifact，摘要写进 Job Summary
- **`pool (fast gate)`**：只跑 `pool`，5 轮，约一分钟，适合当 PR 门禁

也可手动触发并指定套件：Actions → bench → Run workflow → 填 `suites`（如 `quorum,index`）。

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
| ack 等副本、不等 fsync | 省 5.7 ms p50 / 38 ms p99 |
| **禁止**每批 `new byte[]` | 比池化慢 95 µs，每 7 批一次 Gen2，p99 可达 14 ms |
| 热路径缓冲用 `ArrayPool<byte>.Shared` | 0 B/op，512 KB 与 8 MB 都精确复用 |
| 瓶颈不在 CPU：网络 49% / follower 落盘 44% / CPU 7% | 单批 1.41 ms 的分解 |
| 复制发送要并行 | p99 从 5.50 → 2.37 ms |
| Pipe 只在"一包多帧"时赢 | 大批 −20%，小帧 +4.1×（syscall 200,000 → 1,562） |
| **否决** mmap 直读日志区 | 省 0.364 ms/帧，付 0.573 ms/帧缺页税 |
| 索引全内存足够 | 100 万条查找 0.3–0.6 µs，快照替换 3–5 ms；重建才是分水岭（数组 3 ms vs Dictionary 15 ms vs Frozen 40 ms） |
| 控制面用 DotNext，数据面自研 ISR | 见架构文档 |

完整数据与推导：`docs/performance-report-2026-12-06.md`

## 文档索引

| 文档 | 内容 |
|---|---|
| `docs/next-gen-mq-plan-v0.1.md` | 定位、技术赌注、四道 Gate、竞争战略 |
| `docs/architecture-v0.1.md` | 三种部署形态、五层模块、读写路径、故障矩阵 |
| `docs/segment-format-v1.md` | 段文件字节级格式、崩溃恢复算法 |
| `docs/performance-report-2026-12-06.md` | 本轮四组实测汇总 + 决策表 |
| `docs/memory-pool-bench.md` | 缓冲区与内存池 |
| `docs/replication-bench.md` | 复制提交延迟 + 传输成本分解 |
| `docs/pipe-bench.md` | Pipe 收包路径 |
| `docs/mmap-bench.md` | mmap 直读日志区 |
| `docs/index-bench.md` | 索引结构选型（数组 / Dictionary / Frozen / Bf-Tree） |
| `docs/bf-tree-validation.md` | Bf-Tree 稳定性验证（否决） |

## 当前阶段

**Gate 0 — 技术选型验证。** 已完成：存储路径、索引结构、传输模型、内存池、复制语义。

下一步：段格式的崩溃恢复实现与 kill -9 验收。

## 边界

- 全部实测建立在 **Windows / NTFS** 上。Linux 由 CI 覆盖，结论以 CI 为准。
- 单次运行只可信横向比较。绝对值看量级，不要跨机器比。
- 合成负载，不是真实业务 trace。

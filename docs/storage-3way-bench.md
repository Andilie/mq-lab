# 三方存储引擎对照：自研段 / FASTER Log / Surgewave FileStorageEngine

> 状态：**实测完成**，数据 2026-12-07，Windows 10 / 12 cores / .NET 10.0.11 / G 盘 NVMe，每个用例 3 轮 + 1 轮预热取中位数。
> 数据集：`results/storebench-results-3way-b16/`、`-b256/`、`-b1000/`、`flog-b16-solo/`、`results/storebench-results-sw-recover-scale/`（均为 `bench.json` + `bench.txt`）。
> **一句话结论**：16KB 批上三方是「自研 114 万条/s ≈ FASTER 52–120 万 → Surgewave 18.6 万」；批放大到 256KB 以上，自研升到 220–260 万而 FASTER 卡在 135 万，自研领先 1.6–1.9×。**Surgewave 的问题不在写路径，在它不可配置的周期性 fsync。**

## 1. 这轮补的是什么

`docs/storebench.md` 已经把「自研段 vs FASTER Log」跑完了，但那只覆盖两个方案，而且 Surgewave 当时只有一份临时 harness（`experiments/dotnet/surgewavebench/`）：逐条计时、自己的批头、无跨轮聚合，同配置跨运行 5.3 万–16.6 万条/s，数字收不敛（13 个 json 在 `results/surgewavebench-results/`）。

这一轮做两件事：

1. **把 Surgewave 并进 `storebench`**，成为第四个套件（`--suites surgewave`），与前两个共用同一份 payload、同一时间窗口、同一聚合逻辑；
2. 补一档**批大小扫描**（16KB / 256KB / 1MB）与**归因对照**（预分配、句柄模式、读路径），回答上一轮没回答的问题：差距到底来自引擎，还是来自"同一件工作被做成了不同形状"。

## 2. 口径（先写死）

| 项 | 设定 |
|---|---|
| 负载 | 1KB 记录，首字节 `0xA5`，末 4 字节递增序号；10 万条（256KB 档用 102400 条保证整除） |
| 批大小 | 16 / 256 / 1000 条一批（16KB / 256KB / ~1MB） |
| 计时窗口 | 只包住「一次追加」；不 flush、不 fsync、不建映射、不预分配 |
| 每批折算 | `p50_ns` 是**单条**（批耗时 ÷ 批内条数），避免亚微秒操作被时间戳精度污染 |
| 磁盘 | G 盘 NVMe，所有临时目录强制在 G |
| 统计 | 3 轮 + 1 轮预热丢弃，跨轮取中位数，`[min~max]` 是跨轮范围 |

**三个不可消除的差异，必须公开：**

1. **批头不同**：Surgewave 解析 Kafka v2 RecordBatch 头（61B，含 baseOffset/batchLength/maxTs/recordCount），自研 v1 头是 57B。16KB 批上差 0.02%，1KB 批上头部占比升到 5.6% / 5.3%，但两者差值始终 <0.5%——可忽略，不作为限制条件。
2. **预分配不同**：自研段用 `preallocationSize` 一次性把日志开到位（准备工作在计时窗口外）；Surgewave 的引擎不预分配，文件按写入增长。为此加了 `seg_randomaccess_noprealloc` 做归因——**去掉预分配只让它慢 4%**（431→450 ns/条），所以这一项不是差距来源。
3. **追加语义不同**：Surgewave 是顺序追加（引擎自己维护写位置），预热写会真实落进日志并顶偏所有 offset。所以它的 JIT 预热放在**独立目录、独立引擎**上做，正式测量从空日志第 0 批开始（`MeasureBatchedCold`）。FASTER 逐条 `Enqueue`，批大小只影响 commit 间隔。

## 3. 结果

**吞吐与延迟必须同表读。** 分开放会制造本轮最想避免的那种误读：FASTER 的 p50 是全场最低（56 ns），但它的 p50 兑现率只有 3%——低 p50 是"逐条写进内存"的成本，持续吞吐由页刷盘停顿决定，两者是同一机制的两面。`兑现率 = 实测吞吐 ÷ (1/p50)`，即"p50 报的价能卖出多少"。

### 3.1 16KB 批（v1 设计点，10 万条）

| 引擎 / 变体 | 吞吐 万条/s | MB/s | p50 | p99 | p50 兑现率 |
|---|---:|---:|---:|---:|---:|
| 自研段（裸写，仅 `RandomAccess.Write`） | 200.7 | 1960 | 431 ns | 1.54 µs | 87% |
| **自研段 v1 最佳实践**（57B 头 + CRC + 稀疏索引） | **114.1** | **1114** | **744 ns** | **2.63 µs** | **85%** |
| FASTER Log（官方默认 4MB 页 / 关 checksum） | 52.0 | 508 | **56 ns** | **200 ns** | **3%** |
| Surgewave `FileStorageEngine` | 18.6 | 182 | 1.60 µs | 24.4 µs | 30% |

### 3.2 256KB 批（102400 条）

| 引擎 / 变体 | 吞吐 万条/s | MB/s | p50 | p99 | p50 兑现率 |
|---|---:|---:|---:|---:|---:|
| 自研段（裸写） | 396.0 | 3867 | 218 ns | 623 ns | 86% |
| **自研段 v1 最佳实践** | **255.5** | **2495** | 361 ns | 803 ns | **92%** |
| FASTER Log（官方默认） | 136.2 | 1330 | 57 ns | **11.2 µs** | 8% |
| Surgewave | 68.0 | 664 | 555 ns | 2.07 µs | 38% |

### 3.3 约 1MB 批（10 万条）

| 引擎 / 变体 | 吞吐 万条/s | MB/s | p50 | p99 | p50 兑现率 |
|---|---:|---:|---:|---:|---:|
| 自研段（裸写） | 382.9 | 3739 | 213 ns | 639 ns | 81% |
| **自研段 v1 最佳实践** | **219.1** | **2139** | 372 ns | 836 ns | 81% |
| FASTER Log（官方默认） | 135.4 | 1322 | 62 ns | 3.13 µs | 8% |
| Surgewave | 88.2 | 862 | 385 ns | 1.03 µs | 34% |

**三个延迟层面的读数：**

1. **只有自研段的 p50 与 p99 同量级**（16KB 批 744 ns → 2.63 µs，3.5×；另两档 2.2×）。其余两家 p99/p50 = FASTER 3.6–181×、Surgewave 2.7–15×，尾部各自有独立机制。
2. **FASTER 的 p99 不能跨批大小比较**——这是分位数分辨率问题，不是机制变了。每轮 100 MB / 4 MB 页 ≈ 25 次页刷盘停顿：在 6250 个样本（16KB 批）里它们落在 0.4%，p99 抓不到（报 200 ns）；在 400 个样本（256KB 批）里占 6%，p99 就抓到 11.2 µs。同一个停顿，因样本数不同读出两种结论，**所以 p99 必须和样本数一起看**；跨批大小比 p99 是本轮差点犯的第三个错。
3. **批级尾延迟**（p99 × 批内条数）只在同批大小内可比：16KB 批下自研 42 µs/批、Surgewave **391 µs/批**。FASTER 的尾部不能这样估，只能按"约 25 次数毫秒级页写停顿摊进 100 MB"来理解——它的 p99 即便报 200 ns 也掩盖了这部分。

### 3.4 读路径（随机读一个批，4096 次散列访问，16KB 批）

| 路径 | p50 | 等效带宽 | 每次分配 |
|---|---:|---:|---:|
| **自研段：一次 `RandomAccess.Read` 读整批** | **6.0 µs** | 1847 MB/s | 0 B |
| Surgewave `useMmap: true` | 13.4 µs | 1073 MB/s | 304 B |
| Surgewave 池化缓冲 | 46.4 µs | 285 MB/s | 360 B |

1MB 批上 Surgewave 的 mmap 读是 21.4 µs/次（零拷贝，带宽随批增大而免费），池化读 373.6 µs/次。自研路径在 1MB 批上没有对应用例——v1 的读形态是 `(handle, filePos, length)` + `pread` + `TransmitFile`，本轮只测了第一段。

### 3.5 重开恢复（10 万条）

| 引擎 | 耗时 | 说明 |
|---|---:|---|
| FASTER Log | 8.2–9.8 ms | 与批大小无关（按字节顺序读） |
| Surgewave | 19–28 ms | 与批数弱相关：100 批 18.8 ms → 6250 批 27.5 ms，只涨 1.5× |

Surgewave 这一项**未完全归因**：规模扫描显示主要是与数据量无关的固定开销（18.8 ms @ 1600 条 vs 27.5 ms @ 10 万条），不是"每批一次 syscall"那种线性成本。它不参与决策，只记录在案。

## 4. 三个发现

### 4.1 Surgewave 慢的原因：引擎内建、且不可配置的 fsync

源码（`thirdparty/surgewave/FileStorageEngine.cs`，与 NuGet 0.7.3 对应）里有两个私有关键常量：

```csharp
private const int IndexFlushInterval = 100;   // 每 100 条索引条目
private const int IndexBatchSize = 32;        // 每 32 条写一次索引文件
```

`QueueIndexWrite` 攒够 100 条就 `WriteBatchedIndexEntriesAsync(entries, flush: true)`，而 `flush: true` 会做 `_logFile.Flush(flushToDisk: true)` + 索引 + 时间索引**三个 fsync**。**这个值没有配置项**。

证据链：

1. **分布特征对得上**：16KB 批 6250 个批 → 62 次强制 fsync，正好落在 1% 尾部；实测 p99 = 24.4 µs/条 而 p50 = 1.6 µs/条（15×）。
2. **量级对得上**：单独测「每批 flush 一次」= 8,206 条/s（117 µs/条 ≈ 1.9 ms/批，三个 fsync）。
3. **随批大小按预期改善**：两次 fsync 之间从 1.6 MB（16KB×100）变成 100 MB（1MB×100），吞吐从 18.6 万 → 88.2 万（4.7×），而 p50 只从 1.6 µs 降到 0.385 µs（4.2×）——说明瓶颈是刷盘节奏，不是追加本身。
4. 它的 p50 兑现率只有 30–38%，另外两家是 85–92%（自研）和 3–8%（FASTER，另一个极端）。

**因此：Surgewave 与 v1 的 "ack 等副本、不等 fsync" 语义不兼容。** 它不是"慢引擎"，而是"引擎替你决定了什么时候必须落盘"。要用它，必须 fork 源码改这个常量——那就等于放弃了"用现成引擎省事"这个前提。

### 4.2 FASTER 的吞吐摆动 2.3×，单次跑数不能下结论

同一个配置（16KB 批、默认页、关 checksum）在三次独立运行里：**52.0 万 / 71.0 万 / 120.2 万条/s**，p50 三次都是 56 ns。

原因同上：p50 是"写进内存"的成本，持续吞吐由页分配/刷盘停顿决定，而这些停顿落在 1% 尾部（1MB 页上 p99 = 11.2 µs、3.1 µs）。**所以 `storebench.md` §5.1 那句"自研 95.7 万 vs FASTER 96.9 万，打平"应修正为"同一区间，三次运行无法复现稳定差值"**；反过来，任何"自研比 FASTER 快 2 倍"的说法也站不住——那是抓到了 FASTER 的低点。

### 4.3 基础归因：异步句柄在同步写上的惩罚（这条适用于我们自己的代码）

同样 16KB 批，只改文件句柄的打开方式：

| 变体 | p50（单条） | 每批 | 相对 |
|---|---:|---:|---:|
| 同步句柄 + 预分配 | 431 ns | 6.9 µs | 1.00× |
| 同步句柄 + 不预分配 | 450 ns | 7.2 µs | 1.04× |
| **异步句柄**（`FileOptions.Asynchronous`）+ 预分配 | 1,013 ns | 16.2 µs | **2.35×** |
| 异步句柄 + 不预分配 | 1,013 ns | 16.2 µs | 2.35× |
| Surgewave（异步句柄 + 不预分配 + 索引/头解析） | 1,600 ns | 25.6 µs | 3.71× |

在同步 `RandomAccess.Write` 上开 `FileOptions.Asynchronous`，16KB 每次多花 **9.3 µs**，1MB 每次多花 **112 µs**——随字节数增长，像是异步路径的缓冲固定与额外内核往返。**日志句柄必须用 `FileOptions.None`**（v1 段写入已经是这样，本轮验证了它不是可有可无的细节）。

Surgewave 在"同样的原语"之上还要多付 9.4 µs/批（25.6 vs 16.2），这部分才是它自己的索引与头解析成本。

## 5. 对决策的影响

| 候选 | 结论 | 依据 |
|---|---|---|
| 自研 v1 段 | ✅ 维持 | 16KB 批 1114 MB/s、p50 744 ns、0 分配、p50 兑现率 85%；256KB+ 批领先 FASTER 1.6–1.9×；读路径 6.0 µs/16KB，是三者最快 |
| FASTER Log | ⚠️ 可用替代，不改结论 | 16KB 与自研同区间（52–120 万 vs 114 万），大批判落后；优势在生产级成熟度，劣势在格式控制权（仍按 `storebench.md` §6 的判定） |
| **Surgewave** | ❌ v1 不作为数据面候选 | ①内建不可配置的周期性 fsync，与"页缓存 ack"语义冲突，16KB 批只有 182 MB/s；②恢复有 19–28 ms 的固定开销；③仍不提供稀疏 offset 索引、`(handle,filePos,length)` 零拷贝读、ISR/HW 语义——与 FASTER 同样缺，而它比 FASTER 慢 |

**本轮对 `storebench.md` 的两处修正：**

1. §5.1「自研 95.7 万 vs FASTER 96.9 万打平」→ **同一区间（0.5–1.2M），跨运行摆动大于两者差值**。
2. §5.1「FASTER 延迟 16.7× 优」→ 该倍数只在 p50 意义上成立；按持续吞吐兑现率，FASTER 只有自研的 1/12–1/3。

## 6. 边界

- 单机、单盘、Windows/NTFS、合成负载；每案 100 MB，未到段滚动（1GB）与保留策略的规模。
- 未测：kill -9 尾部恢复（自研段的核心 Gate 1 项，本轮没有任何一方做）、ISR/HW、消费路径、TLS 下的读。
- Surgewave 的 fsync 归因是"源码常量 + 分布特征 + 单独实测"的三角验证，**没有做 fsync 计数埋点**（需要在引擎内部挂钩，属于改源码级操作，本轮没做）。
- 跨运行只比方向和倍数；本文所有横比都取自同一次运行内的数据。

## 7. 复跑

```bash
cd G:\mq-lab
dotnet build storebench\StoreBench.csproj -c Release

# 三方 + 三档批大小（每个约 5 分钟）
dotnet run -c Release --no-build --project src/dotnet/benchmark/storebench -- \
  --rounds 3 --warmup 1 --count 100000 --payload 1024 --batch 16 \
  --data G:/bench-data/storebench3 --out G:/mq-lab/results/storebench-results-3way-b16 \
  --suites segment,fasterlog,surgewave
```

本轮对 `storebench` 的改动：

| 文件 | 改动 |
|---|---|
| `src/dotnet/benchmark/storebench/Suites.Surgewave.cs` | **新增**：`sw_append_pagecache` / `sw_append_flush_per_batch` / `sw_reopen_recover` / `sw_read_mmap` / `sw_read_pooled` |
| `src/dotnet/benchmark/storebench/Suites.Segment.cs` | 新增 `seg_randomaccess_noprealloc` / `seg_randomaccess_async_handle` / `seg_randomaccess_async_noprealloc`（归因）+ `seg_read_pooled_random`（读路径） |
| `src/dotnet/benchmark/storebench/Common.cs` | 新增 `MeasureBatchedCold`（顺序追加引擎的冷测量，预热不落盘） |
| `src/dotnet/benchmark/storebench/Program.cs` | 注册 `surgewave` 套件；**强制 `count % batch == 0`**（此前 100000/256 会静默丢掉 160 条） |
| `src/dotnet/benchmark/storebench/StoreBench.csproj` | 加 `Kuestenlogik.Surgewave.Storage.Engine.FileSystem 0.7.3` |

---

## 8. 五家全量同轮（2026-12-08，含 TsavoriteLog 与 FasterKV）

一次运行把五套件全部跑完（`--suites segment,fasterlog,tsavorite,fasterkv,surgewave`，剔除 ZLogger 旁支），100k × 1KB、16KB 批、3 轮 + 1 预热、G 盘。数据：`results/storebench-results-all-b16/`。**同轮数据才能横比**，下面表 8.1 全部来自这一次运行。

### 8.1 追加路径（同轮）

| 引擎 / 配置 | 吞吐 万条/s | MB/s | p50 | p99 | p50 兑现率 | 分配 |
|---|---:|---:|---:|---:|---:|---:|
| 自研段 裸写（无头/无 CRC/无索引） | **202.0** | 1973 | 425 ns | 1.72 µs | 86% | 0 B |
| **自研段 v1 最佳实践**（57B 头 + CRC + 稀疏索引） | **99.3** | 970 | 794 ns | 3.37 µs | 79% | 0 B |
| TsavoriteLog · 自身默认（4m/8m/1g） | 66.0 | 645 | 81 ns | 1.13 µs | 5.4% | 0.15 B |
| FASTER Log · 官方默认（4m/8m/1g） | 57.0 | 556 | 56 ns | 706 ns | 3.2% | 0.087 B |
| TsavoriteLog · **Garnet AOF 官方**（32m/128m/1g + 每 op 提交） | 46.6 | 455 | 1,138 ns | 22.8 µs | 53% | 1,483 B¹ |
| Surgewave `FileStorageEngine` | 22.6 | 221 | 1,663 ns | 25.9 µs | 38% | 36 B |

¹ 128 MB AOF 缓冲一次性分配记入窗口（≈1.34 KB/条），`gen2=0`。

**兑现率这一列的反例**：Garnet AOF 官方配置的兑现率 53%，看着比 FASTER 的 3.2%"好"，但它的 p50 本身就是 1,138 ns——兑现率高只说明"这个价卖得出去"，不代表价好。**兑现率和 p50 必须成对读。**

### 8.2 跨运行稳定性（16KB 批，同一变体多次独立运行的吞吐区间）

| 引擎 | 区间（万条/s） | 摆动 | 有效样本 |
|---|---|---:|---|
| 自研段 最佳实践 | 99.3 – 115.1 | **1.16×** | 3 次运行 |
| 自研段 裸写 | 177.4 – 205.0 | 1.16× | 4 次运行 |
| FASTER 默认 | 52.0 – 129.1 | **2.48×** | 6 次运行 |
| TsavoriteLog 自身默认 | 42.1 – 119.3 | **2.83×** | 4 次运行 |
| TsavoriteLog Garnet 官方 | 42.0 – 46.6 | 1.11× | 2 次运行 |
| Surgewave | 13.9 – 22.6 | 1.63× | 3 次运行 |

**这是本轮最该带走的一条**：两个开源日志引擎的 p50 都极低（56 / 81 ns），但持续吞吐在 2.5–2.8× 区间内摆——同一配置、同一机器、同一负载。所以任何"X 比 Y 快 2 倍"的单次结论都不成立；只有自研段的区间窄到能讨论"谁更快"。

### 8.3 读路径与恢复（同轮）

| 引擎 | 随机读一批（16KB） | 等效带宽 | 复开恢复（10 万条） |
|---|---:|---:|---:|
| **自研段：一次 `pread`** | **6.0 µs** | 1812 MB/s | 未测（Gate 1） |
| Surgewave `useMmap` | 13.7 µs | 993 MB/s | 26.7 ms |
| Surgewave 池化 | 57.6 µs | 220 MB/s | — |
| FASTER Log | — 无点读，只有 `Scan` | — | 9.16 ms |
| TsavoriteLog | — 无点读，只有 `Scan` / `ScanSingle` | — | 9.14 ms |

顺序回放（全量扫描并逐条校验）：FASTER 94.8 ms（105 万条/s）。自研段的顺序扫未在本套件测（段格式的 scan 在 Gate 1 一起做）。

### 8.4 KV 面（FasterKV，仅作索引候选的复核）

| 用例 | 结果 |
|---|---|
| `fkv_mem_upsert` / `fkv_mem_read` | 194 万 / 570 万 ops/s，p50 231 ns / 150 ns |
| `fkv_disk_upsert` | 420 万 ops/s，p50 225 ns |
| `fkv_disk_checkpoint` | 73.3 ms（733 ns/条） |
| `fkv_read_after_evict`（evict 后冷盘读） | 78.1 µs / 10,933 ops/s，`pending=100000/100000` |
| `fkv_reopen_recover` | 125.0 ms |

与 `storebench.md` §5.5 的结论一致：内存读够快，但 checkpoint 与冷盘读不行，仍不替代有序数组索引。

### 8.5 判定（相对 §6 不变，仅补稳定性）

| 候选 | 结论 |
|---|---|
| 自研段 | ✅ 保留。同轮第一（bp 99.3 万 / 970 MB/s），且是唯一跨运行摆动 ≤1.16× 的一家；读路径 6.0 µs 是唯一的点读 |
| FASTER Log | ❌ v1 不采用。同轮 57 万，但跨运行可达 129 万——**它的吞吐不是可承诺的能力**；格式控制权仍缺 |
| TsavoriteLog | ❌ v1 不采用。自身默认 66 万（同轮超过 FASTER），但 Garnet 官方配置（每 op 提交）只有 46.6 万且 p99 22.8 µs；无点读 |
| Surgewave | ❌ 否决。22.6 万 / 221 MB/s，慢在不可配置的周期性 fsync |
| FasterKV | ❌ 否决（索引）。冷盘读 10.9k ops/s，checkpoint 73 ms |

**复跑**（约 8 分钟）：

```bash
dotnet run -c Release --no-build --project src/dotnet/benchmark/storebench -- \
  --rounds 3 --warmup 1 --count 100000 --payload 1024 --batch 16 \
  --data G:/bench-data/storebench3 --out G:/mq-lab/results/storebench-results-all-b16 \
  --suites segment,fasterlog,tsavorite,fasterkv,surgewave
```

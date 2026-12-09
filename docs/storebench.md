# storebench：是否继续自研数据面的实测验证

> 状态：**代码完成，编译通过（0 警告 0 错误），正式实测已完成**。
> 数据：`G:/mq-lab/results/storebench-results-final/bench.txt`（2026-12-07，Windows 10 / 12 cores / .NET 10.0.11 / G 盘 NVMe，3 轮 + 1 轮预热，10 万条 × 1KB）。
> **本文件只回答一个问题：数据面继续自研，还是换成 FASTER Log / FasterKV。**
>
> ⚠️ **2026-12-07 补测修正**：本文只覆盖两方。第三方案（Surgewave `FileStorageEngine`）已并入 harness，并做了批大小扫描与归因对照，见 `storage-3way-bench.md`。其中两条结论已改：
> ① §5.1「自研 95.7 万 vs FASTER 96.9 万打平」→ **同一区间（0.5–1.2M），FASTER 自身跨运行摆动 2.3×，大于两者差值**；
> ② §5.1「FASTER p50 延迟 16.7× 优」→ 仅在 p50 意义上成立（p50 兑现率 FASTER 3–8%，自研 85%）。

## 1. 要回答的问题

`bench` 已证明**自研段文件数据面**在性能上成立（16KB 批、多数派 ack 不等 fsync、窗口 4 是甜点）。但那只是"我们自己的方案能跑多快"，还没有回答**"换成成熟引擎是不是更快、更省事"**。

本轮验证的唯一命题：

> **同样的数据、同样的条数、同样的盘，FASTER Log 的持久日志 / FasterKV 的索引，能不能替代我们的段文件 + 稀疏索引？**

| 层 | 之前的状态 | 本轮 |
|---|---|---|
| **数据面（主问题）** | 自研方案性能已测，但未与现成引擎同口径对比 | ✅ 实测：`segment` vs `fasterlog` / `fasterkv` |
| 元数据共识 | 只有 Kommander 单次提交 645 µs | 不覆盖 |
| 控制面 | 几乎零验证 | 不覆盖 |
| 日志落盘 | 未测 | ⚠️ 旁支实验（ZLogger），**不参与数据面决策** |

ZLogger 和 StreamWriter 只是顺带测的日志库对照，**不是数据面候选，也不构成"要不要自研"的依据**。把它们列进来是为了回答"broker 自己的日志用什么"，与主命题严格分开。

## 2. 依赖与版本

| 包 | 版本 | 用途 |
|---|---|---|
| `Microsoft.FASTER.Core` | 2.6.5 | `FasterLog`、`FasterKV`、checkpoint / recovery |
| `ZLogger` | 2.6.2 | 零分配结构化日志（plain text / JSON 文件输出） |
| TargetFramework | `net10.0` | 与 `bench` 一致 |

项目路径：`G:\mq-lab\storebench\StoreBench.csproj`

## 3. 套件与用例

所有套件使用**同一条 payload**：默认 1024 B，首字节 `0xA5`，末 4 字节为递增序号；回放/恢复时用序号做正确性校验（`ok=1` 表示抽样校验通过）。

### 3.1 `segment`（自研基线）

| 用例 | 含义 |
|---|---|
| `seg_randomaccess_write` | `RandomAccess.Write` + 16KB 连续缓冲，默认 `FileOptions.None` |
| `seg_writeThrough` | 同上，加 `FileOptions.WriteThrough` |
| `seg_write_plus_fsync` | 每批后 `RandomAccess.FlushToDisk` |

### 3.2 `fasterlog`

| 用例 | 含义 |
|---|---|
| `flog_enqueue_null_device` | NullDevice，纯内存追加上限 |
| `flog_enqueue_disk_page1m` | 1 MB page / 16 MB memory / 64 MB segment，同步 `Enqueue` |
| `flog_enqueue_disk_page256k` | 256 KB page / 4 MB memory / 16 MB segment，验证页大小敏感性 |
| `flog_enqueue_commit_every_N` | 每 N 条 `Commit()`，量化提交频率对追加的影响 |
| `flog_enqueue_async_wait_commit` | `EnqueueAsync` + 每批 `WaitForCommitAsync`，模拟 ack 等落盘 |
| `flog_commit_once` | 一次性提交 N 条的墙钟时间，折出 `commit_ns_per_record` |
| `flog_scan_replay` | commit 后重开，完整扫描 N 条并逐条校验 |
| `flog_reopen_recover` | 重开恢复到最新 commit 的时间 |

### 3.3 `fasterkv`

| 用例 | 含义 |
|---|---|
| `fkv_mem_upsert` / `fkv_mem_read` | 纯内存 `long→long` 写 / 读，读时校验值 |
| `fkv_disk_upsert` | 落盘写 |
| `fkv_disk_checkpoint` | `TakeFullCheckpointAsync(FoldOver)` 的时间与每记录成本 |
| `fkv_read_after_evict` | `FlushAndEvict(true)` 后读，`Pending` 走 `CompletePendingWithOutputs` |
| `fkv_reopen_recover` | 重开恢复并抽样校验 |

### 3.4 `zlog`

| 用例 | 含义 |
|---|---|
| `direct_streamwriter` | 直接 `StreamWriter.WriteLine`，无日志框架 |
| `ms_ilogger_streamwriter` | 微软 `ILogger` + 自定义文件 provider（结构化模板） |
| `zlog_plain_file` | `logging.AddZLoggerFile(path)` + `ZLogInformation` |
| `zlog_json_file` | 同上，但 `UseJsonFormatter()` |

指标：`msg_per_s`、`B_per_op`（托管分配）、`gen2`、`bytes_on_disk`、`MBps`、`ok`。

## 4. 运行方式

**所有磁盘数据强制在 G 盘**；`--data` 传非 G 盘路径会直接抛异常。

```bash
cd G:\mq-lab

# 编译
dotnet build storebench\StoreBench.csproj -c Release

# 冒烟（1 轮，小数据量，先确认全套件不报错）
dotnet run -c Release --no-build --project src/dotnet/benchmark/storebench -- ^
  --rounds 1 --warmup 0 --count 4096 --payload 256 --batch 16 --commit-every 512 ^
  --data G:/bench-data/storebench-smoke ^
  --out G:/mq-lab/results/storebench-results-smoke ^
  --suites all

# 正式（3 轮 + 1 轮预热；需要更稳可改 --rounds 10 --warmup 2）
dotnet run -c Release --no-build --project src/dotnet/benchmark/storebench -- ^
  --rounds 3 --warmup 1 --count 100000 --payload 1024 --batch 16 --commit-every 1000 ^
  --data G:/bench-data/storebench ^
  --out G:/mq-lab/results/storebench-results ^
  --suites all

# 某个套件卡住时，单独跑
dotnet run -c Release --no-build --project src/dotnet/benchmark/storebench -- ^
  --rounds 3 --warmup 1 --count 100000 --payload 1024 --batch 16 ^
  --data G:/bench-data/storebench --out G:/mq-lab/results/storebench-results-fasterlog ^
  --suites fasterlog
```

`cmd.exe` 把 `^` 换成 `^` 本身；PowerShell 用反引号 `` ` ``；Git Bash 用 `\`。输出为 `bench.json` + `bench.txt`，`p50_ns=中位数 [min~max]` 是跨轮范围。

| 参数 | 默认 | 说明 |
|---|---|---|
| `--rounds` | 3 | 统计轮数 |
| `--warmup` | 1 | 预热轮数（丢弃） |
| `--count` | 100000 | 每用例记录数 |
| `--payload` | 1024 | 单条字节数 |
| `--batch` | 16 | 批量写入大小（与 v1 设计一致） |
| `--commit-every` | 1000 | FASTER Log 提交间隔 |
| `--data` | `G:/bench-data/storebench` | 临时数据目录，**必须 G 盘** |
| `--out` | `results/storebench-results` | 结果目录 |
| `--suites` | `all` | `segment,fasterlog,fasterkv,zlog` |

## 5. 结果（2026-12-07 正式跑数）

完整数据：`G:/mq-lab/results/storebench-results-final/bench.txt`（全量）、`G:/mq-lab/results/storebench-results-fair/bench.txt`（对等补测）、`G:/mq-lab/results/storebench-results-bestpractice/bench.txt`（官方最佳实践变体）。所有用例 `ok=1`。

### 5.1 主对比：一张表看懂

**条件**：1KB × 10 万条，16KB 批，G 盘 NVMe，3 轮 + 1 轮预热，2026-12-07 重新构建后跑数（`results/storebench-results-bpcompare`）。
**自研列这次用“v1 最佳实践段写入”**：57B batch 头 + 硬件 CRC + 每 4KB 一条稀疏索引 + 16KB 批 + 页缓存 ack。FASTER 列取**官方默认配置**（4MB page / 8MB memory / 1GB segment，关 checksum，单线程）。

| 看什么 | 自研最佳实践段 | FASTER Log（默认配置） | 谁赢 |
|---|---:|---:|---|
| 持续追加吞吐 | 95.7 万条/s | **96.9 万条/s** | FASTER 1.01×（打平） |
| 等效带宽 | 934 MB/s | **946 MB/s** | 打平 |
| 典型延迟 p50 | 938 ns | **56 ns** | FASTER 16.7× |
| 尾延迟 p99 | 3.01 µs | **344 ns** | FASTER 8.7× |
| 每条托管分配 | **0 B** | 0.087 B | 持平 |

> **口径更正（重要）**：此前主表用的是“无头、无 CRC、无索引”的裸写基线（204 万条/s），那不是我们的 v1 数据存储，拿它和 FASTER 比是**偏袒自研**。补上 57B 头 + CRC + 稀疏索引后，自研降到 **95.7 万条/s**，与 FASTER 的 96.9 万基本打平；延迟上 FASTER 明显更好。
>
> 另一边，早前用 1MB page 测出 FASTER p99≈43 µs、写“自研尾延迟 24× 优”，也是配置假象，已撤回两次。

**这意味着什么**：在“1KB 记录 + 单盘 + 每分区单线程顺序写”这个负载上，**自研数据存储不再有吞吐优势，延迟还更差**。继续自研的理由必须换成“格式控制权 + ISR/HW 集成 + 零拷贝读路径”，不能再写“性能更好”。

### 5.2 我们用的是 FASTER Log 的最佳实践吗？

**补测了官方示例推荐的全部主要写法**。结论：**没有一种跑赢官方默认的单线程配置**，原先的单线程测法没有低估 FASTER。

| 官方推荐写法 | 实测吞吐 | 相对自研最佳实践段 | 说明 |
|---|---:|---:|---|
| 单线程 `Enqueue`，1MB page，关 checksum | 96.3 万条/s | 101% | 我最初的调参，**p99 44 µs 是配置假象** |
| **单线程 `Enqueue`，官方默认 4MB page** | **96.9 万条/s** | **101%** | **FASTER 最佳变体，p99 344 ns** |
| `IReadOnlySpanBatch` 批量 16 条（1MB page） | 91.3 万条/s | 95% | 官方示例的 batch 写法，反而更慢 |
| 4 个 writer 线程 + 独立 commit 线程（1MB page） | 98.7 万条/s | 103% | 噪声范围内，没有实质提升 |
| 8 个 writer 线程 + 独立 commit 线程（1MB page） | 76.3 万条/s | 80% | 线程越多争用越重 |
| 4 writer + 独立 commit 线程（默认 4MB page） | 88.2 万条/s | 92% | 换默认 page 也没有超过单线程 |
| `AutoCommit = true` | 38.3 万条/s | 40% | 自动提交最慢 |

**结论**：多线程/批量/自动提交都没有实质跑赢单线程默认配置。FASTER 的并发优势需要“小记录 + 高并发”，本负载是 **1KB 记录 + 单盘 + 每分区单线程顺序写**，page 刷盘和尾部回收占主导。**但重要的是：单线程默认配置已经和自研最佳实践段打平，延迟还更好。**

### 5.3 提交语义：为什么不能等 fsync

| 语义 | 追加吞吐 | 相对我们的 ack |
|---|---:|---|
| 页缓存 ack（FASTER 默认 Enqueue / 自研最佳实践段） | 96.9 万条/s | 1× |
| 每 16 条等一次 `Commit(spinWait:true)` | **3,173 条/s** | **1/305** |

**ack 等持久化提交会让吞吐塌约 300 倍**，既有架构决策“ack 等副本、不等 fsync”得到实证。

### 5.4 FASTER 的强项（但要分开看）

| 动作 | 耗时 | 说明 |
|---|---:|---|
| 一次性提交 10 万条 | 7.08 ms | 71 ns/条，不是瓶颈 |
| 重开恢复到最新 commit | 9.14 ms | 毫秒级 |
| 全量扫描回放并逐条校验 | 87.4 ms | 114 万条/s |

**FASTER 的提交/恢复/回放都是毫秒级，而且追加路径与自研最佳实践段打平**。它不再是“性能不够”的候选，而是一个真实可用的替代方案。

### 5.5 FasterKV：不是索引的更优解

| 看什么 | FasterKV | 我们的有序数组索引 | 谁赢 |
|---|---:|---:|---|
| 单次读（内存） | 175 ns | 173 ns | 持平 |
| 单次读（冷盘，已 evict） | **105.6 µs / 8,323 ops/s**（`pending=100,000/100,000`） | — | 磁盘读比内存慢约 600× |
| 重建/恢复成本 | checkpoint 80.9 ms + 恢复 161.4 ms | 构建 3.37 ms | **自研 24–48×** |

> **验证更正**：早期版本 `fkv_read_after_evict` 在恢复后没再次 evict，`pending=0`，实际读的是内存；已修复为恢复后再 `FlushAndEvict(true)`，现在 10 万条全部走 `Pending`（`CompletePendingWithOutputs`），是真正的冷盘读。

### 5.6 旁支：日志库（不参与主命题）

ZLogger 分配 0.085 B/op（换 64KB `BufferedStream` 后同量级），微软 ILogger 153.7 B/op；直接 StreamWriter 9.19M msg/s 只是**吞吐上限对照**，不是架构组件。详细数字见 `bench.txt`，不参与数据面决策。

## 6. 主命题的结论：继续自研，但理由不是性能

**决策：✅ 继续自研数据面，v1 不引入 FASTER Log / FasterKV。**

| 候选（数据面） | 决策 | 依据 |
|---|---|---|
| 自研最佳实践段（57B 头 + CRC + 索引） | ✅ **保留** | 95.7 万条/s / 934 MB/s / p99 3.01 µs / 0 分配（补测：1114 MB/s、p50 744 ns、256KB 批 2495 MB/s，领先 FASTER 1.6–1.9×） |
| FASTER Log 替代段文件 | ❌ **v1 不采用，但不是因为慢** | 默认配置 96.9 万条/s / 946 MB/s / p99 344 ns——**吞吐打平、延迟更好**。不采用的理由是**控制权**：需要自定义 57B batch 格式、稀疏 offset 索引、`(handle,filePos,length)` 零拷贝读、ISR/HW/leaderEpoch 集成；FASTER 不提供这些，且仓库已停止活跃维护 |
| Surgewave `FileStorageEngine` 替代段文件 | ❌ **否决（v1）** | 引擎内建不可配置的周期性 fsync（`IndexFlushInterval = 100`），16KB 批只有 18.6 万条/s / 182 MB/s，与"页缓存 ack"语义冲突；重开恢复 19–28 ms；同样不提供稀疏索引与零拷贝读。见 `storage-3way-bench.md` |
| FasterKV 替代位点 / 索引存储 | ❌ **否决（v1）** | 内存读 175 ns 与有序数组索引 173 ns 持平，但 checkpoint 80.9 ms + 恢复 161.4 ms，冷盘读仅 8,323 ops/s |
| ack 等待持久化提交 | ❌ **绝对否决** | 3,173 条/s，比页缓存 ack 慢约 300×，再次实证既有架构决策 |

**必须承认的结论**：在 append 这一项上，**自研没有性能优势**。继续自研是“用实现成本换格式与一致性路径的控制权”，不是“我们更快”。如果目标是快速验证、且能接受 FASTER 的格式与 API，FASTER 是合理选择。

**这个结论的边界**：本轮测的是"日志追加 + 索引读写"这一个维度，不覆盖 ISR/HW、leaderEpoch、torn tail 恢复、消费组、Split 迁移。所以它证明的是**自研在 append 性能上不占优，选择自研必须用架构控制权来论证**；它不证明自研已经完备——后者仍需正确性与控制面验证。

### 旁支：日志库（不参与数据面决策）

ZLogger / StreamWriter 的对照只是回答"broker 自己的日志怎么写"，**既不是数据面候选，也不是本次自研决策的依据**：

| 候选（日志） | 结论 | 依据 |
|---|---|---|
| ZLogger | ⚠️ 仅低频结构化/审计日志 | 分配 0.085 B/op（远低于微软 ILogger 153.7），但吞吐跨运行波动；默认 `AddZLoggerFile` 的 bufferSize=1 需改 `BufferedStream` |
| 直接 StreamWriter | 仅作**吞吐上限对照** | 9.19M msg/s 是参照物，不是"架构里新增了一个组件" |

## 7. 判定口径（先写死，避免事后挑数字）

1. **同口径**：`seg_bestpractice_crc_index`（57B 头 + CRC + 稀疏索引）与 `flog_enqueue_default_pagesize` 用同样 count / payload / batch / 数据盘；裸写 `seg_randomaccess_write` 只作上限参考，**不进入主对比**。
2. **ack 语义分开看**：`flog_enqueue_disk_*` 不等待 commit（对应我们的"页缓存多数派 ack"）；`flog_enqueue_async_wait_commit` 每次都等 commit（对应"等 fsync"）。两者不可混为一谈。
3. **正确性优先于吞吐**：`ok=0` 的用例不参与选型讨论，先查原因。
4. **旁支（ZLogger）看分配**：`B_per_op` 是托管分配量；如果吞吐高但 `gen2` 持续增长，不能算通过。此项不参与数据面决策。
5. **跨机器只比方向和倍数**，绝对值只在同一次运行内横向可比（`benchmark-report.md` §8 的边界同样适用）。

## 8. 已知边界

- 本轮不测：元数据共识、控制面、Split range 迁移、跨节点延迟（见 `architecture-v0.2.md` §7 Gate 清单）。
- FASTER KV 用 `long→long`，避免序列化成本掩盖引擎差异；真实位点存储若是变长值，需另测 `SpanByte`。
- ZLogger 文件 provider 是异步落盘；`bytes_on_disk` 在 provider dispose 后统计。
- 首次冒烟曾在 `flog_enqueue_async_wait_commit` 卡死：只调 `WaitForCommitAsync()` 而不主动 `Commit()` 会死等（FASTER 只在页边界自动提交），已修为 `Commit(spinWait:true)`。
- ZLogger 吞吐跨 3 次独立运行波动 0.77M–1.96M msg/s；**分配优势稳定但吞吐方向不稳定**，不要把 ZLogger 放进每条消息的热路径。

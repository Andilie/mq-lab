# benchmark/

性能基准工程。每个工程测**一层**，互不替代；结论写进 `docs/`，数字落 `results/`。

> **层次关系**：微基准 / 协议路径快 ← 存储层慢 ← 端到端最慢。一个上层的数字不能推翻下层的结论，反之亦然。拿存储层的吞吐去否定"16KB 批 ack 等副本"的设计点，就是跨层比较。

## 工程

| 工程 | 测什么 | 何时用 | 详细 |
|---|---|---|---|
| `bench/` | 索引查找、内存池、Pipe、mmap、quorum 语义、pipelining、sendfile —— **子系统与复制语义** | 改了索引/传输/复制实现，要确认没退化 | [README](bench/README.md) |
| `storebench/` | 自研段格式 vs FASTER Log / TsavoriteLog / Surgewave / FasterKV —— **存储引擎层** | 改了段格式或评估换引擎 | [README](storebench/README.md) |

不在本目录的基准：

- `../raftbench/`：元数据层（Kommander 单组提交延迟，G-M1 的落点）。依赖特殊包，不进 CI 门禁。
- 未来的 OMB（Kafka 端到端对比）：Java + YAML，独立子树，不与 .NET 工程混放。

## 跑法

```bash
# 不传 --out：自动落仓库根 results/<runId>/，自带完整溯源
dotnet run -c Release --project src/dotnet/benchmark/bench -- --rounds 3 --suites quorum,index
dotnet run -c Release --project src/dotnet/benchmark/storebench -- --rounds 3 --count 100000 --batch 16

# 传 --out：落到指定目录（CI 用这个，产物上传后丢弃）
dotnet run -c Release --project src/dotnet/benchmark/bench -- --out bench-results
```

> **`--data` 必须在 G 盘。** 默认目录在 G，用系统盘会让 fsync 放大约 1.4 倍。

所有 run 自动写 `results/<runId>/bench.json` + `bench.txt`，并追加到 `results/index.md`。两个工程共用 `../Provenance.cs`，溯源字段一致（git sha / dirty / 命令行 / 全部 config）。

## 计时纪律（违反则数字作废）

1. **对照变体做的事字节数必须相同**。只碰 1 个字节的对照组不算对照。
2. **预热与计时必须隔离**。顺序追加型引擎的预热会真实落盘、顶偏 offset——用 `MeasureBatchedCold` 在独立目录预热。
3. **明确什么在计时窗口外**：引擎 Dispose（含真实 fsync）、文件删除、checkpoint 创建都不计入。
4. **p99 必须和样本数一起看**。同一次停顿在 6250 样本里 p99 抓不到、在 400 样本里就是 11 µs——不能跨批大小横比 p99。
5. **单次跑分不作结论**。同一配置同一机器，FASTER 跨运行 52–129 万（2.5×），自研段 99–115 万（1.16×）。只报区间。

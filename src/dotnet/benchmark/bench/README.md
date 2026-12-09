# bench/ — 子系统与复制语义基准

八个套件，测的是**存储引擎之外**的部分：索引、内存池、收包路径、复制提交、pipelining、零拷贝读。

## 套件

| 套件 | 测什么 |
|---|---|
| `pool` | 缓冲区租用与每批分配的真实成本（含 GC） |
| `pipe` | `System.IO.Pipelines` vs `ReadExactlyAsync` |
| `index` | `Dictionary` / `FrozenDictionary` / 有序数组：查找、构建、快照 |
| `quorum` | 复制提交语义：页缓存 ack vs fsync 后 ack |
| `pipeline` | 复制 pipelining：不同在途窗口的吞吐与延迟 |
| `mmap` | mmap 直读日志区 |
| `sendfile` | 读路径零拷贝（`sendfile` / `TransmitFile` / `bytesPerSend`） |
| `net` | HTTP/3、传输成本分解 |

## 跑法

```bash
dotnet run -c Release --project src/dotnet/benchmark/bench -- --rounds 3 --suites all
dotnet run -c Release --project src/dotnet/benchmark/bench -- --rounds 3 --suites quorum,index
# 与基线比对（p50 涨幅 >25% 退出码为 1）
dotnet run -c Release --project src/dotnet/benchmark/bench -- --baseline results/<runId>/bench.json
```

| 参数 | 说明 |
|---|---|
| `--rounds N` | 轮次，跨轮取中位数（默认 3） |
| `--warmup N` | 预热轮次，丢弃（默认 2） |
| `--suites LIST` | 套件，逗号分隔（默认 all） |
| `--data DIR` | 临时数据目录，**必须在 G 盘** |
| `--out DIR` | 输出目录；不传则自动 `results/<runId>/` |
| `--baseline FILE` | 与上次 `bench.json` 比对 |

## 计时边界

- **fsync 在计时窗口之外**：显式 fsync 的代价单独作为一个用例测（`quorum` 的 `fsync` 变体），不混进页缓存 ack 的数字。
- **跨轮聚合**：中位数 + 跨轮 min/max；`p50_ns_min` / `p50_ns_max` 是离散度，不是误差棒。
- **基线比对只读 p50**，因为 p99 的分辨率随样本数变化，跨配置比会误判。

结论见 `docs/benchmark-report.md`（30 轮权威版）。

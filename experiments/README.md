# experiments/ — 归档实验

这里放**一次性实验与历史迭代**，按语言分子目录（当前只有 `dotnet/`）。规则只有一条：

> **不进 `src/dotnet/mq-lab.slnx`，不进 CI 门禁。** 它们只保证"源码可读、文档里的数字可追溯"，不保证"随时能构建"。

CI 里有一个单独的 `build-archive` 矩阵会编译其中大多数工程（排除依赖 Garnet 的 `bfbench`），用来防止归档腐烂；但它不跑、不产出数字。

| 目录 | 内容 | 与主线 `bench/` 的关系 | 文档依据 |
|---|---|---|---|
| `dotnet/bench-fsync/` | 批大小 × fsync 策略 | 部分（`transport` 的 M1） | `docs/file-io-guide.md` |
| `dotnet/bench-gc/` | group commit（4 writer） | 未覆盖 | `docs/benchmark-report.md` |
| `dotnet/bfbench/` | Bf-Tree 稳定性验证（结论：否决） | 未覆盖；依赖 Garnet，不进 CI | `docs/bf-tree-validation.md` |
| `dotnet/fileio/` | 文件 IO 对照的代码载体 | 未覆盖 | `docs/file-io-guide.md` |
| `dotnet/http3bench/` | HTTP/3 传输成本 | 未覆盖 | `docs/benchmark-report.md` |
| `dotnet/idxbench/` … `dotnet/idxbench5/` | 索引结构五轮迭代 | 部分（`index`；Bf-Tree 变体未进主线） | `docs/index-bench.md` |
| `dotnet/mmapbench/` | mmap 直读日志区 | ✅ `mmap` | `docs/mmap-bench.md` |
| `dotnet/pipebench/` | Pipe vs `ReadExactly` | ✅ `pipe` | `docs/pipe-bench.md` |
| `dotnet/poolbench/` | 缓冲区与内存池 | ✅ `pool` | `docs/memory-pool-bench.md` |
| `dotnet/quorumfloor/` | quorum 提交下界 | ✅ `quorum` | `docs/replication-bench.md` |
| `dotnet/sendfilebench/` | 读路径零拷贝 | ✅ `sendfile` | `docs/sendfile-bench.md` |
| `dotnet/surgewavebench/` | Surgewave 原始跑分 | **已被 `storebench/Suites.Surgewave.cs` 取代**（口径更严：跨轮聚合 + 冷测量） | `docs/storage-3way-bench.md` |
| `dotnet/transportbench/` | 传输成本分解 | ✅ `transport` | `docs/replication-bench.md` |
| `dotnet/wirespike/` | **Gate 0**：手写 Kafka wire broker + 真实客户端连通验证 + 差分骨架 | 不进主线（一次性验证工程，结论已固化） | `docs/kafka-api-whitelist.md`、`docs/kafka-wire-spike.md` |

"✅"只表示**主题**被主线覆盖，不表示用例等价——主线套件每个只有 1–6 个计时点，归档工程常有 3–8 个变体。要删除某个归档工程，必须先用同一份数据跑旧工程与 `bench/` 对齐数字。

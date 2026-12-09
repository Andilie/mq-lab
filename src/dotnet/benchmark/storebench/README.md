# storebench/ — 存储引擎层基准

同一份 payload、同一条数、同一块 G 盘，横比自研段格式与第三方日志/索引引擎。**同轮数据才能横比**——不同运行之间的绝对值受磁盘状态与引擎自身摆动影响。

## 套件

| 套件 | 引擎 | 关键发现 |
|---|---|---|
| `segment` | 自研 57B 头 + CRC + 稀疏索引 | 唯一有按 offset 点读（`pread` 6 µs/批）；FASTER/Tsavorite 只有 `Scan` |
| `fasterlog` | FASTER Log 2.6.5 | p50 极低（56 ns）但跨运行吞吐 52–129 万（2.5×），不可承诺 |
| `tsavorite` | TsavoriteLog（随 Garnet 2.2.14） | Garnet 官方 AOF 配置（每 op 提交）是最慢一档；改 commit 频率比调页大小重要 |
| `surgewave` | Surgewave FileStorageEngine 0.7.3 | 慢在引擎内建、不可配置的"每 100 批 fsync" |
| `fasterkv` | FasterKV | 内存读快，但冷盘读 10.9k ops/s、checkpoint 73 ms —— 否决作索引 |
| `zlog` | ZLogger 旁支 | 日志库对照，不参与数据面决策 |

## 跑法

```bash
dotnet run -c Release --project src/dotnet/benchmark/storebench -- \
  --rounds 3 --warmup 1 --count 100000 --payload 1024 --batch 16 \
  --suites segment,fasterlog,tsavorite,surgewave
```

| 参数 | 说明 |
|---|---|
| `--count N` | 消息条数，**必须能被 `--batch` 整除**（否则尾部静默丢弃，直接报错退出） |
| `--payload N` / `--batch N` | 单条字节数 / 每批条数 |
| `--commit-every N` | 手动提交间隔（默认 1000） |
| `--rounds` / `--warmup` / `--suites` / `--data` / `--out` | 同 `bench/` |

## 计时边界（这条最容易出错）

- **Surgewave 是顺序追加**：引擎自己维护写位置，预热写会真实落盘、顶偏 offset。必须用 `MeasureBatchedCold` 在独立目录预热——`bench/` 的 `MeasureBatched` 不能直接用在这里。
- **Dispose 含真实 fsync**，发生在计时窗口之外。
- **异步句柄陷阱**：同步 `RandomAccess.Write` 配 `FileOptions.Asynchronous` 会让 16KB 每次多 9.3 µs（2.35×）。日志句柄用 `FileOptions.None`。
- **p50 兑现率**（p50 折出的上限 ÷ 实测吞吐）比 p50 本身更有用：自研 79–92%，FASTER 3–8%，Surgewave ~38%。兑现率和 p50 必须成对读。

结论见 `docs/storage-3way-bench.md`（§8 五家全量同轮）与 `docs/storebench.md`。

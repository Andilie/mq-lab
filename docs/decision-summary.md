# 决策总纲：全部模式与最终选择

日期：2026-12-07
依据：`benchmark-report.md`（30 轮全量 + 三次 GitHub Actions CI 交叉验证）、`raft-bench.md`、`architecture-v0.1.md`

> 本文是把所有跑过的模式、测过的结论、定下的选择收拢成一份清单。
> 数字不是 SLO——同一次运行内的横向关系可信，跨机器只能看量级。
> 设计细节见 `architecture-v0.1.md`，原始数字见各分项的 `*-bench.md`。

---

## 0. 总纲

**性能侧的全部决策压缩成四句话：**

1. **缓冲**：池化 + Span/Memory 语义，每批零分配
2. **写路径**：攒 16KB 批 → 页缓存 ack → 等多数派副本 → 窗口 4 → 后台批量 fsync
3. **读路径**：明文冷段走 OS 零拷贝，TLS 无零拷贝可用
4. **索引**：不可变有序数组 + 原子替换

**性能已不是风险项。** 三次独立 CI（含警告修复前后）验证所有决策稳定，剩余工作应投入正确性——段格式 v1 的崩溃恢复、ISR 边界、HW/leaderEpoch，而不是继续压延迟。

---

## 1. 缓冲与内存管理

| 模式 | 30 轮 p50 | 结论 |
|---|---|---|
| `ArrayPool<byte>.Shared` | 18.2 µs | ✅ **采用**，0 B/op |
| 纯 Span（无租用） | 18.6 µs | 与池化等价，API 不契合 |
| `MemoryPool<byte>.Shared` | 18.0 µs | 24 B/op，无优势 |
| `new byte[512KB]` 每批分配 | 231.9 µs | ❌ 慢 12.7×，p99 3.81 ms |

**Span/Memory 语义约定**（2026-12-07 全仓库统一）：缓冲变量一律 `Span<byte>` 或 `Memory<byte>`，`new byte[]` 只作后端存储。能用 Span 用 Span，跨 `await` 或进 `ReadOnlyMemory<byte>` 字段用 `Memory<byte>`。保留的 13 处裸 `byte[]` 全部是被测对象或第三方 API 签名要求，详见 `benchmark-report.md` §2.5。

---

## 2. 网络传输

| 模式 | 关键数字 | 结论 |
|---|---|---|
| 小帧 1KB：`Pipe` vs `ReadExactly` | 1004 vs 322 MB/s | ✅ **Pipe 收小帧**，快 3.1×（syscall 摊薄） |
| 大批 512KB：`ReadExactly` vs `Pipe` | 1843 vs 1518 MB/s | ✅ **ReadExactly 直落目标缓冲**，Pipe 是纯开销 |
| TCP 并行发两路 follower | 1186.9 vs 1146.8 µs | ❌ **废弃**，三次 CI 符号翻转，连方向都不稳定 |
| HTTP/2 + Kestrel 接收 | ~200 MB/s | ❌ 数据面用裸 socket（765 MB/s），HTTP 只给控制面 |

---

## 3. 复制与提交

### 3.1 同步模式（stop-and-wait + 等 ack）

**本质：一次往返一道门槛。** 发一批、停住、等 ack、再发下一批。吞吐被 RTT 严格锁死：`吞吐 ≈ 批大小 / RTT`。窗口固定为 1，没有队列堆积，延迟可预测、方差小——这是它相对 pipelining 的唯一优势。

三道门槛的成本（Linux CI 页缓存为例）：

| 门槛 | 1KB | 16KB | 512KB | 特征 |
|---|---|---|---|---|
| 基线：leader + 1 follower，页缓存 ack | 31.3 µs | 34.1 µs | 386 µs | RTT 主导，跨平台稳定 |
| acks=all（多等一个 follower） | +3% | +11% | +23% | **近乎免费**——三个 ack 几乎同时到 |
| fsync 后 ack（在页缓存之上） | 9.5× | 10.7× | 10.2× | p99 爆炸（runner 盘 24 ms），完全不可预测 |

**等副本很便宜，等 fsync 极贵**——这就是同步模式的全部故事。

批大小是吞吐的唯一杠杆（Linux，页缓存多数派）：

| 批大小 | p50 | 吞吐 |
|---|---|---|
| 1KB | 31.3 µs | 32,372 msg/s |
| 16KB | 34.1 µs | 397,356 msg/s |
| 512KB | 386 µs | 1,374,511 msg/s |

1KB→16KB 延迟几乎不变（31→34 µs）吞吐涨 12 倍；16KB→512KB 延迟涨 11 倍吞吐只涨 3.5 倍。**16KB 是同步模式的甜点。**

### 3.2 pipelining 与最终选择

| 模式 | 结果 | 结论 |
|---|---|---|
| ack 等页缓存 vs 等 fsync | 1KB 96 vs 730 µs | ✅ **等副本不等 fsync**，快 7.6× |
| acks=多数派 vs 全部 | 1KB 96 vs 123 µs | ✅ **多数派**，等全部贵 12–40% |
| 同步窗口 1（16KB 批） | 133,890 msg/s | 延迟基线，p99 240 µs |
| **pipelining 窗口 4** | **231,430 msg/s** | ✅ **采用**，+1.7× 吞吐，p99 392 µs |
| 窗口 16 / 64 / 256 | 295k / 291k / 26k msg/s | ❌ 饱和且方差爆炸，窗口 256 p99 达 9.5 ms |
| 16KB 批 × 窗口 1 vs 1KB × 窗口 256 | 133,890 / 240 µs vs 26,127 / 9,527 µs | ✅ **攒批远比加大窗口有效**（5.1× / 好 39.7×） |

---

## 4. 存储与读路径

| 模式 | 关键数字 | 结论 |
|---|---|---|
| `RandomAccess.Write`（同步、显式 offset） | — | ✅ **日志追加**，不用 FileStream/async/WriteThrough |
| mmap 首触 / 预触 / 临时缓冲 | 454 / 288 / 306 µs | ❌ **否决 mmap**：缺页税 166 µs > 省下拷贝 17 µs |
| `TransmitFile(ps=256K)` | 1253 MB/s | ✅ Windows 明文冷段；ps=default 只有 452 MB/s |
| Linux `sendfile(2)` | p50 20–31 µs | ✅ Linux 明文冷段 |
| TLS `SslStream.Write` | 328 MB/s | 无零拷贝可用，~3× 代价；kTLS 收益仅 7% 且 .NET 拿不到 key |

---

## 5. 索引

| 模式 | 查找 | 构建 | 内存 | 结论 |
|---|---|---|---|---|
| `Dictionary` | 54.8 ns | 15.8 ms | 31 MB | 查找快但重建贵 |
| `FrozenDictionary` | 66.1 ns | 50.7 ms | 51 MB | ❌ 三项全输 |
| **有序数组 + 二分** | 173.1 ns | **3.37 ms** | **7.6 MB** | ✅ **采用**，重建快 4.7×，查找差异只占 fetch 的 0.03% |

---

## 6. 架构层（无跑分，靠机制推理定稿）

| 维度 | 选择 | 否决理由 |
|---|---|---|
| 数据面一致性 | 自研段文件 + ISR/HW + leaderEpoch | Raft 库做数据面开销大、粒度不匹配 |
| 元数据共识 | 强一致 storage（定义面/路由面） | 位点面走本地 KV + 异步，不进共识 |
| 复制单元 | Raft per partition（元数据）/ ISR per partition（数据） | 单组 Raft 无法支撑分区级并行 |
| 存算分离 | 吸收 Pulsar/Oxia 的 coordinator 不进数据路径、term fencing | 但不引入 BookKeeper 依赖 |
| 部署形态 | all-in-one 与分离双形态 | 同一套数据面，控制面可伸缩 |

---

## 7. 否决清单（不要再碰）

- 并行发送（符号翻转，不是"收益小"而是"方向不稳定"）
- mmap 直读日志区（缺页税永远要交）
- FrozenDictionary（读/内存/重建三项全输）
- kTLS（收益 7%，且 .NET 拿不到 traffic key）
- 大窗口 pipelining（≥16 方差不可控，256 尾延迟 9.5 ms）
- 每批 `new byte[]`（慢 12.7×，p99 毫秒级）
- 现成 Raft 库做数据面（8.8 µs/KB 序列化成本，见 `raft-bench.md`）
- 位点进共识（本地 KV + 异步即可）

---

## 8. 三条方法论铁律（被推翻 7 次后沉淀）

1. **每个变体做的事，字节数必须相同**——否则测的是不同工作
2. **计时窗口内外的准备必须相同**——预触碰不算免费，缺页税迟早要交
3. **跨系统对比必须同机、同客户端、同 acks**——平台差异会翻转符号

补充第四条（2026-12-07 新增）：**看基准数字，先核对"这个吞吐的分母到底等了谁"**——quorum 曾把"等全部"的墙钟吞吐贴到多数派行，掩盖了 25–30% 的真实差距，见 `benchmark-report.md` §2.5 勘误。

---

## 9. 架构验证状态（2026-12-07）

| 层 | 已验证 | 未验证 / 在办 | 证据 |
|---|---|---|---|
| 数据面性能 | 16KB 批、多数派 ack、窗口 4、零拷贝读、索引结构 | 万级连接、真实业务 trace | `benchmark-report.md` 30 轮 + 3 次 CI |
| 数据存储（自研段文件） | 写路径吞吐、页缓存 ack 语义、torn tail/CRC 设计 | 崩溃恢复、ISR 边界、torn tail 的**实现** | `segment-format-v1.md` |
| 数据存储（第三方引擎） | 同语义下自研最佳实践段（57B 头 + CRC + 索引）95.7 万条/s / p99 3.01 µs vs FASTER Log 96.9 万 / p99 344 ns：**吞吐打平，延迟 FASTER 更好**；多线程/批量/AutoCommit 无实质提升；FasterKV 冷盘读 105.6 µs、checkpoint 80.9 ms + 恢复 161.4 ms | 变长值 `SpanByte`、FastCommitMode 未测；**已撤回“裸写 204 万”与“1MB page p99 43 µs”两个偏袒/失真口径** | `results/storebench-results-bpcompare` |
| 日志落盘 | ZLogger 分配 2.65 B/op（缓冲流 0.09）；直接 StreamWriter 11.6M msg/s | ZLogger 吞吐跨 3 次运行波动 0.77M–1.96M msg/s，需更多轮次 | `results/storebench-results-final` |
| 元数据共识 | Kommander 单次提交 645 µs | 批量提交 p99、leader 切换风暴 | `raft-bench.md`；Gate G-M1 |
| 控制面 | 无 | kill -9 broker 后 HW 推进时间、1 万分区 ISR 心跳流量 | Gate G-M2 / G-M3 |
| 存算分离（Split） | 架构推理 | range 迁移抖动、跨节点一跳延迟、broker 出站带宽 | `architecture-v0.2.md` §7 G-S1~S3 |

**读法**：性能风险已关闭；正确性与控制面风险仍开放。**本轮主命题是"是否继续自研数据面"**：同语义实测后，自研最佳实践段与 FASTER **append 吞吐打平、延迟略差**，所以结论仍是**继续自研，但理由变成格式/零拷贝读/ISR 集成等控制权，不再是性能优势**（见 `docs/storebench.md` §6）。ZLogger 那几行只是旁支的日志库对照，**不参与数据面决策**。

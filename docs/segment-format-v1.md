# 段文件格式 v1（草案）

日期：2026-12-06　状态：待评审

> 设计目标：**单次追加、整段删除、offset 直接寻址、读路径零拷贝。**
> 所有整数小端序（little-endian）。

---

## 1. 文件组成

每个段由三个文件构成，文件名带 baseOffset（20 位十进制，补零）：

```
00000000000000000000.log     数据（只追加）
00000000000000000000.index   稀疏 offset 索引（只追加）
00000000000000000000.time    时间索引（只追加）
```

- 段大小上限：**1 GiB**（可配）
- 滚动条件：达到大小上限，或存在时间超过 `segment.max.age`（默认 1 小时）
- 删除：**整段删除三个文件**，O(1)，不做 compaction

---

## 2. Batch 头（固定 57 字节）

一个 batch 是追加的最小单位，也是 CRC 的校验单位。

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | `magic` | `0x53 0x57 0x52 0x56`（"SWRV"） |
| 4 | 2 | `version` | 当前为 1 |
| 6 | 2 | `flags` | bit0=压缩, bit1=事务, bit2=控制批 |
| 8 | 4 | `length` | **整个 batch 的字节数（含头）** |
| 12 | 4 | `crc32c` | 覆盖 `[16, length)` |
| 16 | 8 | `baseOffset` | 本批第一条记录的 offset |
| 24 | 8 | `baseTimestamp` | Unix 毫秒 |
| 32 | 4 | `recordCount` | 本批记录数 |
| 36 | 4 | `payloadBytes` | 头之后的字节数 |
| 40 | 1 | `compression` | 0=无, 1=LZ4, 2=ZSTD |
| 41 | 2 | `producerEpoch` | 幂等生产者用 |
| 43 | 8 | `producerId` | 幂等生产者用 |
| 51 | 4 | `leaderEpoch` | fence 用，见 §7 |
| 55 | 2 | `reserved` | 对齐，置 0 |

**设计取舍**

- **固定 57 字节头**：解析时只需读 57 字节即可判断完整性，不需要可变长解析。多花几十字节换确定性，值得。
- **CRC 覆盖 `[16, length)`**：不覆盖 magic/version/length/crc 自身。这样可以在不知道最终长度时先算 CRC（写入时 `length` 最后回填）。
- **`length` 含头**：单字段即可算出 batch 边界，恢复时不需要二次计算。

---

## 3. Record 布局（payload 内）

未压缩时 payload 是连续的 record；压缩时 `payloadBytes` 是压缩后长度，解压后按同样规则解析。

每条 record：

| 字段 | 编码 | 说明 |
|---|---|---|
| `keyLen` | varint | -1 表示 null |
| `key` | bytes | |
| `valueLen` | varint | -1 表示 null |
| `value` | bytes | |
| `headerCount` | varint | |
| 重复 `headerCount` 次 | | `headerKeyLen` + key + `headerValueLen` + value |

varint 用 LEB128。选它是因为 key/value 长度通常 < 128，一字节即可；固定 int32 会为每条记录多花 8 字节。

---

## 4. 稀疏 offset 索引（`.index`）

定长 8 字节条目：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | `relOffset`（= offset - segmentBaseOffset，uint32） |
| 4 | 4 | `filePos`（该 batch 在 `.log` 中的起始字节位置） |

- 每写入 `indexIntervalBytes`（默认 **4096**）新增一条
- 段的第一条必有一条（`relOffset=0, filePos=0`）
- 查找：读全部条目进内存（100 万条 = 8 MB），二分找 `relOffset <= target` 的最大项，再从该 `filePos` 顺序扫到目标 offset

**为什么是稀疏不是稠密**：4 KB 一条，索引占数据量的 0.2%。稠密索引会到 8 字节/条，占比可能超过 5%。

---

## 5. 时间索引（`.time`）

定长 12 字节条目：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 8 | `timestamp`（Unix 毫秒） |
| 8 | 4 | `relOffset` |

- 每 `timeIndexIntervalMs`（默认 **1000**）记录一条
- 用于 `seek by timestamp`：二分找到最后一个 `timestamp <= T` 的条目，再顺序找精确 offset
- 时间戳在批内单调不减，若出现回退（客户端时钟问题），记录实际值但不修正——**由上层按 `baseTimestamp` 判断**

---

## 6. 恢复算法（torn tail）

崩溃后可能留下"写了一半"的尾部。判定规则**只认 CRC**，不信长度字段。

```
pos = 0
lastGood = 0
while pos + 57 <= fileLength:
    header = read(pos, 57)
    if header.magic != 'SWRV' or header.version != 1:  break
    if header.length < 57 or pos + header.length > fileLength:  break
    if crc32c(read(pos+16, header.length-16)) != header.crc32c:  break
    if header.baseOffset != expectedOffset:  break          // offset 必须连续
    lastGood = pos + header.length
    expectedOffset += header.recordCount
    pos = lastGood
truncate(file, lastGood)
```

三条要点：

1. **只认 CRC**。长度字段可能是垃圾，CRC 是唯一可信的完整性判据。
2. **offset 必须连续**。这是比 CRC 更强的约束——即使 CRC 碰巧通过，offset 不连续也说明数据错乱。
3. **截断而非修复**。损坏的尾部直接丢弃，不尝试拼接。已 ack 的数据不在这里（它们在 HW 之内，早已落盘）。

索引恢复：截断后，从最后一个有效索引项开始顺序重扫，补齐尾部索引条目。

---

## 7. 读写接口

### 写

```csharp
ValueTask<AppendResult> AppendAsync(
    ReadOnlySequence<byte> clientBatch,   // 客户端已组批
    CancellationToken ct);

readonly record struct AppendResult(long BaseOffset, long LastOffset, int BytesWritten);
```

实现要点：

- **必须拷成连续 buffer**。.NET 没有 `pwritev`，分多次写会破坏"一次 append 原子性"。
- 用 `ArrayPool<byte>.Shared.Rent(n)`，**不用 `ToArray()`**——每批一次，但每秒几百批，不能产生垃圾。
- 拷贝时同时做两件事：**回填 `baseOffset`**（broker 分配）、**重算 CRC32C**（覆盖 `[16, length)`）。
- 用 `System.IO.Hashing.Crc32C`（硬件加速，实测 ~20 GB/s，1 MB 批约 50 µs）。
- 写完后更新内存索引，**不 fsync**（持久性靠副本，见架构文档 §3）。

### 读

```csharp
// 返回可直接 sendfile 的区间；跨段时返回 false 并给出本段可用长度
bool TryGetRange(long offset, int maxBytes, out SafeFileHandle handle, out long filePos, out int length);
```

要点：

- 读路径**不分配、不拼接**。上层拿 `(handle, filePos, length)` 直接 `sendfile` 到 socket。
- 跨段时**分两次发送**，绝不拼成一个 buffer——拼接会破坏零拷贝，代价是 100 倍。
- 索引查找用 `ReadOnlySpan<byte>` 接口；若 key 来自网络 `ReadOnlySequence`，先 `stackalloc byte[64]` 拷进来再查（见 index-bench v5）。

---

## 8. 不变量

1. `.log` 只追加，已写字节**永不修改**
2. `baseOffset` 严格单调递增，批内 offset 连续
3. 段内第一个 batch 的 `baseOffset` == 文件名中的数字
4. CRC 覆盖 `[16, length)`，任何字节改动都会被发现
5. 索引条目只追加，且 `filePos` 指向一个 batch 的起始
6. 删除以段为单位，不存在"段内部分删除"

---

## 9. 待确认的三个取舍

| # | 选项 | 当前选择 | 备选 |
|---|---|---|---|
| 1 | Batch 头长度 | **固定 57 字节** | 可变长（省 20 字节/批，解析变复杂） |
| 2 | Record 长度编码 | **varint (LEB128)** | 固定 int32（解析快，每记录多 8 字节） |
| 3 | 校验算法 | **CRC32C（硬件加速）** | xxHash64（更快，但非标准，需自带实现） |

三条都可以改，因为**都还没写代码**。改的代价现在最低。

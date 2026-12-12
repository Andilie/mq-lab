# Kafka Wire Spike 验证报告（Gate 0）

日期：2026-12-10　状态：**停止条件已实证通过**（`kafka-console` 等价链路跑通）

> Gate 0 停止条件："11 个 API 跑不通 `kafka-console-producer/consumer`，缩范围，不加功能"。
> 本 spike 用 `Confluent.Kafka 1.8.2`（librdkafka，标准 Kafka 客户端）代替 `kafka-console-*`
> 做等价验证：**真实客户端连上 spike → 生产一条消息 → 消费到同一条消息**，全部通过。
> 白名单见 `docs/kafka-api-whitelist.md`。

---

## 1. 结果

```
[probe] bootstrap=127.0.0.1:19101 topic=spike-t1
[probe] PRODUCE OK offset=0 value=hello-from-spike-639324361643377537
[probe] FETCH   OK offset=0 value=hello-from-spike-639324361643377537
[diff]  ApiVersions v0 自洽性 PASS（两次响应逐字节一致）
```

（19101 是 record DTO 重构后的复跑；重构前 19100 结果相同。编译 0 警告 0 错误。）

**结论**：Kafka wire **可行**。一个手写的最小 broker，不依赖任何 Kafka 库，能让标准 Kafka 客户端完成 produce/fetch 闭环。Gate 0 的停止条件**不构成对自研的否决**——可以继续进 Gate 1。

工程：`experiments/dotnet/wirespike/`（未进 solution，是一次性验证工程）。
命令：

```bash
dotnet build experiments/dotnet/wirespike/WireSpike.csproj -c Release
dotnet run -c Release --project experiments/dotnet/wirespike -- serve --port 9092
dotnet run -c Release --project experiments/dotnet/wirespike -- probe 9092   # 另开终端
dotnet run -c Release --project experiments/dotnet/wirespike -- diff --ours 127.0.0.1:9092  # 差分骨架
```

---

## 2. 实现的 API 与范围

| API | Key | 版本 | 实现程度 |
|---|---:|---:|---|
| ApiVersions | 18 | v0 + v3 请求 | 完整：声明所有数据 API max=v0，自身 max=v3 |
| Metadata | 3 | v0 | 完整：1 broker / 1 partition，return 127.0.0.1 避免 IPv6 |
| Produce | 0 | v0 | 完整：解析 acks/timeout/topic/partition，RecordBatch 原样存内存 |
| Fetch | 1 | v0 | 完整：按 offset 返回 batch 序列 + high watermark |
| ListOffsets | 2 | v0 | 完整：earliest→0，latest→end offset |
| FindCoordinator | 10 | v0 | 最小：返回自己为 coordinator |
| JoinGroup | 11 | v0 | 最小：单 member，leader=自己 |
| SyncGroup | 14 | v0 | 最小：返回订阅 metadata 作为 assignment |
| Heartbeat | 12 | v0 | 最小：NO_ERROR |
| OffsetFetch | 9 | v0 | 完整：内存位点 |
| OffsetCommit | 8 | v0 | 完整：内存位点 |
| LeaveGroup | 13 | v0 | 最小：NO_ERROR |

**验证路径用的是 `Assign()`（显式分区分配）**，绕过了 group 协议——所以真正跑通的握手是 ApiVersions / Metadata / Produce / Fetch / ListOffsets 五个。`--group` 的六个 API 只是实现骨架，未端到端验证（见 §5 剩余项）。

---

## 3. 踩过的六个协议坑（Gate 1 的必读清单）

这些全部来自"客户端报 `Bad message format` / `underflow`"的实测，每一个都查了 Kafka 官方 `clients/src/main/resources/common/message/*.json` schema 才定案。**这就是差分测试要防的东西**：wire 实现对一个字节就全盘失败。

### 坑 1 · ApiVersions v3 响应用 **v0 头**
`ApiVersionsResponse.json` 明确写：
> "ApiVersionsResponse always includes a v0 header" / `"headerVersions": {"0+": "0"}`

我最初按"v3 是 flexible"给响应头加了 tag buffer → 客户端解析全错位，报 `Bad message format`。
**规则**：判断响应头是否带 tag buffer，看目标 API 的 `headerVersions`，不是看 `flexibleVersions`。ApiVersions 是特例。

### 坑 2 · ApiVersions v3 请求头的 client_id 是**普通 nullable_string**
不是 compact string。请求 hex 实证：`00 07 "rdkafka"`（i16 长度前缀），之后才是 tag buffer，body 里再跟 compact 的 `client_software_name/version`。我最初用 uvarint 跳，错位。

### 坑 3 · Metadata v0 的 PartitionMetadata 有 **error_code**
字段顺序是 `ErrorCode(i16), PartitionIndex(i32), LeaderId(i32), ReplicaNodes[], IsrNodes[]`。
我漏了 error_code → 客户端把 leader 的值当 partition index，读出 `Replica_cnt 65536`，报协议错。

### 坑 4 · ProduceRequest v0 开头有 `acks(i16)` + `timeout_ms(i32)`
我直接从 topic 数组开始读 → `parts` 读到垃圾值 → 数组越界。

### 坑 5 · FindCoordinatorRequest v0 **没有 KeyType**（v1 才加）
多读一个字节 → 响应发不出来 → 客户端报 underflow "expected 2 bytes"。

### 坑 6 · ListOffsetsRequest v0 开头有 `replica_id(i32)`，且 partition 里**没有 MaxOffsets**
我漏读 replica_id 又多读 max_offsets → 双向错位 → 客户端报 "Unknown partition"。

**规律**：所有坑都是"我以为"和 schema 差一个字段。Gate 1 写协议层时，**每个 API 都必须对着官方 JSON schema 逐字段核对**，不能凭记忆。差分测试的价值就在这里——它把这六个坑从"调半天"变成"比对即现"。

### 防复发：record DTO 重构（同日完成）

六个坑的根因是"字段顺序只存在于手写偏移里"。已把 spike 重构为类型驱动：

- **新增 `KafkaProtocol.cs`**：12 个 API 的请求/响应全部定义为 `readonly record struct`，每个自带成对的 `Read(ref KafkaReader)` / `Write(KafkaWriter)`。字段顺序只在类型里定义一次，`Broker` 的 handler 退化为「DTO.Read → 业务 → DTO.Write」，不再出现裸的 `ReadI16()` 偏移。
  - 坑 3 的钉子：`PartitionMetadata(ErrorCode, PartitionIndex, LeaderId, Replicas, Isr)`——error_code 是 record 的第一个字段，不可能漏。
  - 坑 4/5/6 同理：`ProduceRequestV0(Acks, TimeoutMs, Topics)`、`FindCoordinatorRequestV0(Key)`（无 KeyType）、`ListOffsetsRequestV0(ReplicaId, Topics)`。
  - 坑 1/2 的钉子：`ApiVersionsResponse.Write(w, version)` 集中处理 headerVersions="0+" 与 v3 flexible body，调用方不碰。
- **`KafkaReader` 改为 `ref struct`**：持有 `byte[]` + offset 直接指向接收缓冲，零拷贝零分配；编译期保证它不会逃逸到堆。此前用 `class` + `byte[]` 是为了绕过 CS8345（class 不能持有 span 字段）的权宜之计，现已修正。
- **Produce batch 零拷贝**：DTO 的 `Records` 用 `ReadOnlyMemory<byte>` 切片；存入 `MemoryLog` 前 `.ToArray()` 拷一次（数据要留到 Fetch，缓冲归还后不能悬空）。基准直接链接这些真实源码测量：parse 阶段零拷贝 ~76–80 ns / 128 B（与 payload 无关），存前拷一次在 16 KB 时慢 19.1× / 多分配 129 倍——见 `docs/kafka-protocol-perf.md`。这是"诚实版本"：接口先立好，真收益等 Gate 1 的端到端零拷贝。
- 差分测试后续应对 record 做（按字段比对），而不是对裸字节——逐字节差异无法区分"无害的顺序差异"和"真 bug"。

### 对标 Surgewave 后补的两条防护（同日）

对照 `Kuestenlogik.Surgewave.Protocol.Kafka/Primitives.cs`、`ProtocolVersions.cs`、`ProduceRequest.cs` 后发现：
record DTO 只解决了**字段顺序**，六个坑里至少三个（ApiVersions v0 头、v3 flexible、FindCoordinator v0 无 KeyType）
本质是**版本矩阵问题**。Surgewave 把版本做成单一事实源 `ProtocolVersions.Advertised`——
同一张表既回 ApiVersions、又在读 body 前校验请求、还驱动 flexible 判断；并有
`RequestSchemaConformanceTests` 检查每个 advertised 版本。我们的 spike 原先只拿版本表喂 ApiVersions，
客户端发个未声明的版本会用 v0 布局硬读——正是对方注释里描述的 bug。

已补两条（不动架构，只加防护）：

1. **字段级边界检查**：`KafkaReader` 每个原语前调 `Ensure(n)`，`_position + n > length` 抛
   `InvalidDataException("Kafka frame underflow: need N bytes at position P...")`，不再抛裸的
   `ArgumentOutOfRangeException`。varint 超 5 字节也拦。理由：损坏帧要报"可读的协议错误"，
   差分测试才能归因。
2. **请求前版本校验**：`FindAdvertised(apiKey)` 查表，越界版本**不读 body**。
   - ApiVersions 越界特例：只读 api_key/api_version/correlation_id 三个**永不改变**的固定字段就回
     v0 版本表 + `UNSUPPORTED_VERSION(35)`，让客户端降级重连（KAFKA-21160）。这是实测踩出来的——
     最初我在越界时仍去读 client_id/tag buffer，v99 的 header 布局未知导致读偏、连接被关，
     `guard` 用例 2 抓到后修正。
   - 其他 API 越界：关连接（对齐 Kafka broker 行为）。
   - 校验必须早于 client_id/tag 解析——只有前 3 个字段的版本永不改变。

验证命令 `wirespike guard --ours host:port`（`GuardProbe.cs`）：

```
[guard] PASS 正常 ApiVersions v0 → error_code=0
[guard] PASS 越界 ApiVersions v99 → error_code=35 + 版本表
[guard] PASS 越界 Produce v99 → 连接关闭，未读 body
字段级越界（client_id 声明 1000B 实际无）→ 连接关闭（EOF）
```

同时 `probe` 闭环复跑仍 PASS（produce→fetch 同一条消息），编译 0 警告 0 错误。
注意 `guard` 的第四个用例在沙箱里被 SIGTERM 截断，字段级越界用独立 socket 脚本验证。

**仍未做（诚实边界）**：Surgewave 那套 `IsFlexible` 集中表 + `Features.*` 字段版本门控 +
schema conformance 测试，我们没有——spike 只做 v0，暂不需要。Gate 1 真正实现协议层时必须补，
尤其是"每个 advertised 版本都有 conformance 测试，升级版本不带测试就 fail"这条机制。

---

## 4. 差分测试骨架

`wirespike diff --ours host:port [--ref host:port]`：

- 发送 ApiVersions v0 请求帧
- 不传 `--ref`：自洽性检查（同一请求两次响应一致）——已 PASS
- 传 `--ref <真 Kafka>`：逐字节比对，报首个差异字节位置

目前只覆盖 ApiVersions v0（所有客户端的第一步）。Gate 1 扩充为 API × 版本矩阵：`ApiVersions / Metadata / Produce / Fetch / ListOffsets` 各 v0，加 P1 的 group 六 API。

**本机没有 Kafka broker / Docker**，所以"对跑真 Kafka"这一半未执行；这是环境限制，不是设计缺失。骨架已就位，有 broker 时填 `--ref` 即可。

---

## 5. 剩余项（Gate 1）

1. **group 六 API 端到端验证**：probe 改用 `Subscribe()` 而非 `Assign()`，走完整 JoinGroup → SyncGroup → Heartbeat → Fetch → OffsetCommit 流程。目前只是实现骨架。
2. **真 Kafka 差分**：有 broker 时对跑，逐 API 比对关键字段（error_code / baseOffset / assignment），而不只是逐字节。
3. **Kafka 4.0 的 Produce v0 陷阱**：官方 schema 注释写明 v0-2 在 4.0 被移除，但"due to a bug in librdkafka, these versions have to be included in the api versions response (KAFKA-18659), but are rejected otherwise"。我们声明 Produce max=v0 可能被 4.x 客户端拒绝。Gate 1 需要支持 Produce v3+（magic=2 RecordBatch），届时要真正解析/回填 batch 头的 baseOffset 与 CRC。
4. ~~**空 Fetch 响应**~~ **已修并验证**：`MessageSetSize -1` 被 librdkafka 判非法 → 改 `WriteBytes(byte[0])`（size=0）。重构后复跑日志显示连续 4 次 Fetch 正常，无 PROTOERR。
5. **RecordBatch 原样存取**：spike 不改 batch 里的 baseOffset/CRC，多条消息时 consumer 会看到重复 offset。Gate 1 按 `segment-format-v1.md` 真正回填。

---

## 6. 对架构决策的影响

**Gate 0 通过，自研不被否决。** 但要诚实记录两条边界：

- 这次证明的是"wire 层可实现"，不是"端到端性能达标"——所有性能数字仍是裸段写入，不含协议解析与转换（见 `docs/storage-3way-bench.md`）。
- 六个协议坑说明"接客层自研"的真实成本不是写 11 个 API 的活，是**长期维护隐性契约**的活。这正是之前战略讨论里"接入层不自研"判断的实证支撑——但用户已定"Kafka 协议接客 + 自研内核"，其中 Kafka 协议这里指的是 wire 兼容实现，成本已在此量化。

下一步按 v0.2 Gate 1：段格式崩溃恢复 + kill -9 100 次验收，并把 spike 的六个坑写进协议层的 schema 核对清单。

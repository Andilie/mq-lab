using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using static WireSpike.KafkaProtocol;

namespace WireSpike;

/// <summary>极简内存日志：只验证 wire 连通，不验证段格式/持久化正确性（那是 Gate 1 的段格式做的事）。</summary>
internal sealed class MemoryLog
{
    private readonly object _gate = new();
    private readonly Dictionary<(string Topic, int Partition), List<(long Offset, byte[] Batch)>> _log = new();

    public long Append(string topic, int partition, byte[] batch)
    {
        lock (_gate)
        {
            var list = Get(topic, partition);
            long offset = list.Count == 0 ? 0 : list[^1].Offset + 1;
            list.Add((offset, batch));
            return offset;
        }
    }

    public (List<byte[]> Batches, long HighWatermark) Fetch(string topic, int partition, long offset)
    {
        lock (_gate)
        {
            var list = Get(topic, partition);
            var result = list.Where(x => x.Offset >= offset).Select(x => x.Batch).ToList();
            long hw = list.Count == 0 ? 0 : list[^1].Offset + 1;
            return (result, hw);
        }
    }

    public long EndOffset(string topic, int partition)
    {
        lock (_gate)
        {
            var list = Get(topic, partition);
            return list.Count == 0 ? 0 : list[^1].Offset + 1;
        }
    }

    private List<(long Offset, byte[] Batch)> Get(string topic, int partition)
    {
        if (!_log.TryGetValue((topic, partition), out var list))
            _log[(topic, partition)] = list = new List<(long, byte[])>();
        return list;
    }
}

/// <summary>最小 group 状态：单 coordinator、单 member、位点放内存。</summary>
internal sealed class GroupState
{
    private readonly object _gate = new();
    private readonly Dictionary<string, Group> _groups = new();

    public void Join(string groupId, string memberId, byte[]? subscription)
    {
        lock (_gate)
        {
            if (!_groups.TryGetValue(groupId, out var g))
                _groups[groupId] = g = new Group();
            g.Leader ??= memberId;
            g.Subscription = subscription;
        }
    }

    public byte[]? Assignment(string groupId) => _groups.TryGetValue(groupId, out var g) ? g.Subscription : null;
    public string Leader(string groupId) => _groups.TryGetValue(groupId, out var g) ? g.Leader ?? "" : "";
    public long Offset(string groupId, string topic, int partition)
        => _groups.TryGetValue(groupId, out var g) && g.Offsets.TryGetValue((topic, partition), out var o) ? o : -1;

    public void Commit(string groupId, string topic, int partition, long offset)
    {
        lock (_gate)
        {
            if (!_groups.TryGetValue(groupId, out var g)) _groups[groupId] = g = new Group();
            g.Offsets[(topic, partition)] = offset;
        }
    }

    private sealed class Group
    {
        public string? Leader;
        public byte[]? Subscription;
        public readonly Dictionary<(string, int), long> Offsets = new();
    }
}

/// <summary>
/// 协议分发。handler 只做三件事：DTO.Read → 业务 → DTO.Write。
/// 字段顺序完全在 KafkaProtocol 的 record 里，这里不出现裸的字段偏移读取。
/// </summary>
internal sealed class Broker(int port, bool verbose)
{
    // (key, min, max)：ApiVersions 自身声明到 v3（客户端就是用它问的），其余只到 v0。
    private static readonly ApiVersion[] Versions =
    [
        new(0, 0, 0), new(1, 0, 0), new(2, 0, 0), new(3, 0, 0),
        new(8, 0, 0), new(9, 0, 0), new(10, 0, 0),
        new(11, 0, 0), new(12, 0, 0), new(13, 0, 0), new(14, 0, 0),
        new(18, 0, 3)
    ];

    private readonly MemoryLog _log = new();
    private readonly GroupState _groups = new();

    public async Task RunAsync(CancellationToken ct)
    {
        var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Start();
        Console.Error.WriteLine($"[spike] listening on localhost:{port}");
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var client = await listener.AcceptTcpClientAsync(ct);
                _ = Task.Run(() => HandleClientAsync(client, ct), ct);
            }
        }
        finally { listener.Stop(); }
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        await using (var stream = client.GetStream())
        {
            var lenBuf = new byte[4];
            while (!ct.IsCancellationRequested)
            {
                if (!await ReadExactlyAsync(stream, lenBuf, ct)) return;
                int len = BinaryPrimitives.ReadInt32BigEndian(lenBuf);
                if (len <= 0 || len > 64 * 1024 * 1024) return;
                var body = new byte[len];
                if (!await ReadExactlyAsync(stream, body, ct)) return;
                var response = HandleRequest(body);
                if (response is null) return; // 越界版本：不读 body，关连接（对齐 Kafka broker）
                var frame = new byte[4 + response.Length];
                BinaryPrimitives.WriteInt32BigEndian(frame, response.Length);
                response.CopyTo(frame, 4);
                await stream.WriteAsync(frame, ct);
            }
        }
    }

    private static async Task<bool> ReadExactlyAsync(NetworkStream s, byte[] buf, CancellationToken ct)
    {
        int read = 0;
        while (read < buf.Length)
        {
            int n = await s.ReadAsync(buf.AsMemory(read), ct);
            if (n == 0) return false;
            read += n;
        }
        return true;
    }

    /// <summary>
    /// 版本是否越出 Advertised 表。这张表是单一事实源：同一份既回 ApiVersions，
    /// 又在读 body 前校验请求——防止用最新布局去读一个带新字段的版本（字段被误读成别的东西）。
    /// 不在表里的 API 不拦（Kafka 行为）。
    /// </summary>
    private static ApiVersion? FindAdvertised(short apiKey)
    {
        foreach (var v in Versions) if (v.Key == apiKey) return v;
        return null;
    }

    private byte[]? HandleRequest(byte[] payload)
    {
        // ref struct 只活在这个同步方法栈上：零拷贝指向 payload，不分配。
        var r = new KafkaReader(payload);
        short apiKey = r.ReadI16();
        short version = r.ReadI16();
        int corr = r.ReadI32();

        // ---- 版本校验必须早于 header 余下部分的解析 ----
        // 只有 api_key / api_version / correlation_id 三个固定字段的版本永不改变；
        // 此后 client_id / tag buffer 的布局随版本而变，一个我们不认识的版本读下去必然错位。
        var advertised = FindAdvertised(apiKey);
        bool outside = advertised is { } a && (version < a.Min || version > a.Max);
        var w = new KafkaWriter().WriteI32(corr);

        if (outside && apiKey == 18)
        {
            // ApiVersions 特例：客户端用它探测版本，不能关连接——只读前三个固定字段就回
            // v0 版本表 + UNSUPPORTED_VERSION，让客户端从中选一个我们支持的版本重连（KAFKA-21160）。
            Console.Error.WriteLine($"[spike] api=18 v{version} 越界 → 只读固定头, 回 v0 版本表 + UNSUPPORTED_VERSION");
            new ApiVersionsResponse(Versions).Write(w, 0, errorCode: 35);
            return w.ToArray();
        }
        if (outside)
        {
            // 其他 API：Kafka broker 行为——不读 body，关闭连接
            Console.Error.WriteLine($"[spike] api={apiKey} v{version} 越界（表内 {advertised!.Value.Min}-{advertised.Value.Max}）→ 关连接");
            return null;
        }

        // ApiVersions v3 的 client_id 是普通 nullable_string（i16 长度），之后才是 tag buffer。
        string? clientId = r.ReadString();
        bool flexibleHeader = apiKey == 18 && version >= 3;
        if (flexibleHeader) r.SkipUvarint(); // request header tag buffer

        if (verbose)
        {
            Console.Error.WriteLine($"[spike] api={apiKey} v{version} corr={corr} client={clientId}");
            if (apiKey == 18) Console.Error.WriteLine($"[spike] REQ hex={Convert.ToHexString(payload)}");
        }

        // ApiVersionsResponse 的 headerVersions="0+"：即使 v3 也用 v0 头，无 tag buffer。
        // 其余 API 协商到 v0，同样无 tag buffer。故响应 header 只写 correlation_id。

        try
        {
            switch (apiKey)
            {
                case 18: new ApiVersionsResponse(Versions).Write(w, version); break;
                case 3: HandleMetadata(ref r, w); break;
                case 0: HandleProduce(ref r, w); break;
                case 1: HandleFetch(ref r, w); break;
                case 2: HandleListOffsets(ref r, w); break;
                case 10: HandleFindCoordinator(ref r, w); break;
                case 11: HandleJoinGroup(ref r, w); break;
                case 14: HandleSyncGroup(ref r, w); break;
                case 12: HandleHeartbeat(ref r, w); break;
                case 9: HandleOffsetFetch(ref r, w); break;
                case 8: HandleOffsetCommit(ref r, w); break;
                case 13: HandleLeaveGroup(ref r, w); break;
                default: break; // 白名单外：回空 body
            }
        }
        catch (ArgumentOutOfRangeException e)
        {
            // KafkaReader 热路径只靠 Span 自带检查（省 22%），越界时这里是唯一转换点——
            // 把运行时的 ArgumentOutOfRange 变成可读的协议错误，差分测试才能归因。
            Console.Error.WriteLine($"[spike] api={apiKey} FRAME UNDERFLOW: {e.Message}");
        }
        catch (InvalidDataException e)
        {
            Console.Error.WriteLine($"[spike] api={apiKey} FRAME ERROR: {e.Message}");
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[spike] api={apiKey} error: {e.Message}");
        }
        return w.ToArray();
    }

    // ---------- 核心四 API：字段顺序全在 record 里 ----------

    private void HandleMetadata(ref KafkaReader r, KafkaWriter w)
    {
        var req = MetadataRequestV0.Read(ref r);
        var topics = req.Topics.Length == 0 ? new[] { "__spike_default" } : req.Topics;
        var topicMeta = topics.Select(t => new TopicMetadata(t,
        [
            new PartitionMetadata(0, 0, 0, [0], [0]) // error_code, index, leader, replicas, isr
        ])).ToArray();
        new MetadataResponseV0([new BrokerMetadata(0, "127.0.0.1", port)], topicMeta).Write(w);
    }

    private void HandleProduce(ref KafkaReader r, KafkaWriter w)
    {
        var req = ProduceRequestV0.Read(ref r);
        var responses = req.Topics.Select(t =>
        {
            var parts = t.Partitions.Select(p =>
            {
                // parse 阶段零拷贝（DTO 里是 ReadOnlyMemory 切片），存进内存日志前拷一次。
                // 这是诚实版本：不假装零拷贝能跨缓冲生命周期。真正的端到端零拷贝要等 Gate 1
                // 把接收池化 + 直接落盘串起来（见 docs/kafka-protocol-perf.md）。
                byte[] owned = p.Records.ToArray();
                return new PartitionProduceResponse(p.Index, 0, _log.Append(t.Name, p.Index, owned));
            }).ToArray();
            return new TopicProduceResponse(t.Name, parts);
        }).ToArray();
        new ProduceResponseV0(responses).Write(w);
    }

    private void HandleFetch(ref KafkaReader r, KafkaWriter w)
    {
        var req = FetchRequestV0.Read(ref r);
        var responses = req.Topics.Select(t =>
        {
            var parts = t.Partitions.Select(p =>
            {
                var (batches, hw) = _log.Fetch(t.Topic, p.Partition, p.Offset);
                // 多个 RecordBatch 拼成一段 bytes；空 MessageSet 用 byte[0]（-1 会被 librdkafka 判非法）
                byte[] records = batches.Count == 0 ? [] : batches.SelectMany(b => b).ToArray();
                return new FetchPartitionResponse(p.Partition, 0, hw, records);
            }).ToArray();
            return new FetchTopicResponse(t.Topic, parts);
        }).ToArray();
        new FetchResponseV0(responses).Write(w);
    }

    private void HandleListOffsets(ref KafkaReader r, KafkaWriter w)
    {
        var req = ListOffsetsRequestV0.Read(ref r);
        var responses = req.Topics.Select(t =>
        {
            var parts = t.Partitions.Select(p =>
            {
                long off = p.Timestamp == -2 ? 0 : _log.EndOffset(t.Name, p.PartitionIndex);
                return new ListOffsetsPartitionResponse(p.PartitionIndex, 0, [off]);
            }).ToArray();
            return new ListOffsetsTopicResponse(t.Name, parts);
        }).ToArray();
        new ListOffsetsResponseV0(responses).Write(w);
    }

    // ---------- group 六 API（最小可用响应） ----------

    private void HandleFindCoordinator(ref KafkaReader r, KafkaWriter w)
    {
        _ = FindCoordinatorRequestV0.Read(ref r);
        new FindCoordinatorResponseV0(0, 0, "127.0.0.1", port).Write(w);
    }

    private void HandleJoinGroup(ref KafkaReader r, KafkaWriter w)
    {
        var req = JoinGroupRequestV0.Read(ref r);
        var subscription = req.Protocols.Length == 0 ? null : req.Protocols[0].Metadata;
        _groups.Join(req.GroupId, req.MemberId, subscription);
        string leader = _groups.Leader(req.GroupId);
        new JoinGroupResponseV0(0, 1, "range", leader, req.MemberId,
            [new JoinGroupMember(req.MemberId, subscription)]).Write(w);
    }

    private void HandleSyncGroup(ref KafkaReader r, KafkaWriter w)
    {
        var req = SyncGroupRequestV0.Read(ref r);
        new SyncGroupResponseV0(0, _groups.Assignment(req.GroupId) ?? []).Write(w);
    }

    private void HandleHeartbeat(ref KafkaReader r, KafkaWriter w)
    {
        _ = HeartbeatRequestV0.Read(ref r);
        new HeartbeatResponseV0(0).Write(w);
    }

    private void HandleOffsetFetch(ref KafkaReader r, KafkaWriter w)
    {
        var req = OffsetFetchRequestV0.Read(ref r);
        var responses = req.Topics.Select(t =>
        {
            var parts = t.Partitions.Select(p =>
                new OffsetFetchPartitionResponse(p, _groups.Offset(req.GroupId, t.Name, p), null, 0)).ToArray();
            return new OffsetFetchTopicResponse(t.Name, parts);
        }).ToArray();
        new OffsetFetchResponseV0(responses).Write(w);
    }

    private void HandleOffsetCommit(ref KafkaReader r, KafkaWriter w)
    {
        var req = OffsetCommitRequestV0.Read(ref r);
        _groups.Commit(req.GroupId, req.Topic, req.Partition, req.Offset);
        // v0 响应 body 为空
    }

    private void HandleLeaveGroup(ref KafkaReader r, KafkaWriter w)
    {
        _ = LeaveGroupRequestV0.Read(ref r);
        new LeaveGroupResponseV0(0).Write(w);
    }
}

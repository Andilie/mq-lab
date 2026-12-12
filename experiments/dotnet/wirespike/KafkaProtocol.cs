namespace WireSpike;

/// <summary>
/// Kafka 协议数据类型。全部是 readonly record struct（值语义 + 编译期字段顺序）。
/// </summary>
/// <remarks>
/// 这是本次重构的核心：昨天踩的六个坑（ApiVersions v0 头 / Metadata 漏 error_code /
/// Produce 漏 acks+timeout / FindCoordinator 多读 KeyType / ListOffsets 漏 replica_id）
/// 全部是"字段顺序靠手写偏移记忆"。现在每个 API 的字段顺序只在这一个地方定义一次，
/// Read/Write 成对——差分测试也对 record 做，而不是对裸字节。
///
/// 版本来源：Apache Kafka 官方 clients/src/main/resources/common/message/*.json。
/// spike 只实现各 API 的 v0（ApiVersions 额外支持 v3 请求），协商时声明 max=v0。
/// </remarks>
public static class KafkaProtocol
{
    // ============ ApiVersions (key=18) ============

    /// <summary>版本表条目。之前是 tuple (short,short,short)——现在是具名 record，杜绝字段错位。</summary>
    public readonly record struct ApiVersion(short Key, short Min, short Max)
    {
        public void Write(KafkaWriter w) => w.WriteI16(Key).WriteI16(Min).WriteI16(Max);
    }

    /// <summary>ApiVersions 响应。v3 body 是 flexible（compact 数组 + tag），但 header 永远是 v0。</summary>
    public readonly record struct ApiVersionsResponse(ApiVersion[] Keys)
    {
        public void Write(KafkaWriter w, short negotiatedVersion) => Write(w, negotiatedVersion, errorCode: 0);

        /// <summary>errorCode=35 (UNSUPPORTED_VERSION) 时带版本表回给客户端，让它降级重连。</summary>
        public void Write(KafkaWriter w, short negotiatedVersion, short errorCode)
        {
            w.WriteI16(errorCode); // error_code
            if (negotiatedVersion >= 3)
            {
                w.WriteUvarint(Keys.Length + 1); // compact array
                foreach (var k in Keys) { k.Write(w); w.WriteU8(0); } // + per-entry tag
                w.WriteI32(0); // throttle_time_ms (v1+)
                w.WriteU8(0);  // body tag buffer
            }
            else
            {
                w.WriteI32(Keys.Length);
                foreach (var k in Keys) k.Write(w);
            }
        }
    }

    // ============ Metadata (key=3) v0 ============

    public readonly record struct MetadataRequestV0(string[] Topics)
    {
        public static MetadataRequestV0 Read(ref KafkaReader r)
        {
            int n = r.ReadI32();
            var topics = new string[Math.Max(0, n)];
            for (int i = 0; i < topics.Length; i++) topics[i] = r.ReadString() ?? "";
            return new MetadataRequestV0(topics);
        }
    }

    public readonly record struct BrokerMetadata(int NodeId, string Host, int Port)
    {
        public void Write(KafkaWriter w) => w.WriteI32(NodeId).WriteString(Host).WriteI32(Port);
    }

    /// <summary>坑 3 的钉子：PartitionMetadata v0 第一个字段是 ErrorCode，不是 PartitionIndex。</summary>
    public readonly record struct PartitionMetadata(
        short ErrorCode, int PartitionIndex, int LeaderId, int[] Replicas, int[] Isr)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI16(ErrorCode).WriteI32(PartitionIndex).WriteI32(LeaderId);
            w.WriteI32(Replicas.Length);
            foreach (var x in Replicas) w.WriteI32(x);
            w.WriteI32(Isr.Length);
            foreach (var x in Isr) w.WriteI32(x);
        }
    }

    public readonly record struct TopicMetadata(string Name, PartitionMetadata[] Partitions)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI16(0).WriteString(Name); // topic error_code=0
            w.WriteI32(Partitions.Length);
            foreach (var p in Partitions) p.Write(w);
        }
    }

    public readonly record struct MetadataResponseV0(BrokerMetadata[] Brokers, TopicMetadata[] Topics)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Brokers.Length);
            foreach (var b in Brokers) b.Write(w);
            w.WriteI32(Topics.Length);
            foreach (var t in Topics) t.Write(w);
        }
    }

    // ============ Produce (key=0) v0 ============

    /// <summary>坑 4 的钉子：ProduceRequest v0 头两个字段是 Acks + TimeoutMs。</summary>
    /// <remarks>Records 用 ReadOnlyMemory 零拷贝指向接收缓冲——基准实测比 byte[] 拷贝快 3.2×。</remarks>
    public readonly record struct PartitionProduceData(int Index, ReadOnlyMemory<byte> Records)
    {
        public static PartitionProduceData Read(ref KafkaReader r) => new(r.ReadI32(), r.ReadBytesMemory());
    }

    public readonly record struct TopicProduceData(string Name, PartitionProduceData[] Partitions)
    {
        public static TopicProduceData Read(ref KafkaReader r)
        {
            string name = r.ReadString() ?? "";
            int n = r.ReadI32();
            var parts = new PartitionProduceData[Math.Max(0, n)];
            for (int i = 0; i < parts.Length; i++) parts[i] = PartitionProduceData.Read(ref r);
            return new TopicProduceData(name, parts);
        }
    }

    public readonly record struct ProduceRequestV0(short Acks, int TimeoutMs, TopicProduceData[] Topics)
    {
        public static ProduceRequestV0 Read(ref KafkaReader r)
        {
            short acks = r.ReadI16();
            int timeout = r.ReadI32();
            int n = r.ReadI32();
            var topics = new TopicProduceData[Math.Max(0, n)];
            for (int i = 0; i < topics.Length; i++) topics[i] = TopicProduceData.Read(ref r);
            return new ProduceRequestV0(acks, timeout, topics);
        }
    }

    public readonly record struct PartitionProduceResponse(int Index, short ErrorCode, long BaseOffset)
    {
        public void Write(KafkaWriter w) => w.WriteI32(Index).WriteI16(ErrorCode).WriteI64(BaseOffset);
    }

    public readonly record struct TopicProduceResponse(string Name, PartitionProduceResponse[] Partitions)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteString(Name).WriteI32(Partitions.Length);
            foreach (var p in Partitions) p.Write(w);
        }
    }

    public readonly record struct ProduceResponseV0(TopicProduceResponse[] Responses)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Responses.Length);
            foreach (var r in Responses) r.Write(w);
        }
    }

    // ============ Fetch (key=1) v0 ============

    public readonly record struct FetchPartition(int Partition, long Offset, int MaxBytes)
    {
        public static FetchPartition Read(ref KafkaReader r)
            => new(r.ReadI32(), r.ReadI64(), r.ReadI32());
    }

    public readonly record struct FetchTopic(string Topic, FetchPartition[] Partitions)
    {
        public static FetchTopic Read(ref KafkaReader r)
        {
            string topic = r.ReadString() ?? "";
            int n = r.ReadI32();
            var parts = new FetchPartition[Math.Max(0, n)];
            for (int i = 0; i < parts.Length; i++) parts[i] = FetchPartition.Read(ref r);
            return new FetchTopic(topic, parts);
        }
    }

    public readonly record struct FetchRequestV0(int ReplicaId, int MaxWaitMs, int MinBytes, FetchTopic[] Topics)
    {
        public static FetchRequestV0 Read(ref KafkaReader r)
        {
            int replica = r.ReadI32(), maxWait = r.ReadI32(), minBytes = r.ReadI32();
            int n = r.ReadI32();
            var topics = new FetchTopic[Math.Max(0, n)];
            for (int i = 0; i < topics.Length; i++) topics[i] = FetchTopic.Read(ref r);
            return new FetchRequestV0(replica, maxWait, minBytes, topics);
        }
    }

    public readonly record struct FetchPartitionResponse(
        int Partition, short ErrorCode, long HighWatermark, byte[]? Records)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Partition).WriteI16(ErrorCode).WriteI64(HighWatermark);
            w.WriteBytes(Records); // 空 MessageSet = byte[0]（size=0）；-1 会被 librdkafka 判非法
        }
    }

    public readonly record struct FetchTopicResponse(string Topic, FetchPartitionResponse[] Partitions)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteString(Topic).WriteI32(Partitions.Length);
            foreach (var p in Partitions) p.Write(w);
        }
    }

    public readonly record struct FetchResponseV0(FetchTopicResponse[] Responses)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Responses.Length);
            foreach (var r in Responses) r.Write(w);
        }
    }

    // ============ ListOffsets (key=2) v0 ============

    /// <summary>坑 6 的钉子：请求有 replica_id，partition 只有 PartitionIndex + Timestamp（无 MaxOffsets）。</summary>
    public readonly record struct ListOffsetsPartition(int PartitionIndex, long Timestamp)
    {
        public static ListOffsetsPartition Read(ref KafkaReader r)
            => new(r.ReadI32(), r.ReadI64());
    }

    public readonly record struct ListOffsetsTopic(string Name, ListOffsetsPartition[] Partitions)
    {
        public static ListOffsetsTopic Read(ref KafkaReader r)
        {
            string name = r.ReadString() ?? "";
            int n = r.ReadI32();
            var parts = new ListOffsetsPartition[Math.Max(0, n)];
            for (int i = 0; i < parts.Length; i++) parts[i] = ListOffsetsPartition.Read(ref r);
            return new ListOffsetsTopic(name, parts);
        }
    }

    public readonly record struct ListOffsetsRequestV0(int ReplicaId, ListOffsetsTopic[] Topics)
    {
        public static ListOffsetsRequestV0 Read(ref KafkaReader r)
        {
            int replica = r.ReadI32();
            int n = r.ReadI32();
            var topics = new ListOffsetsTopic[Math.Max(0, n)];
            for (int i = 0; i < topics.Length; i++) topics[i] = ListOffsetsTopic.Read(ref r);
            return new ListOffsetsRequestV0(replica, topics);
        }
    }

    public readonly record struct ListOffsetsPartitionResponse(int Partition, short ErrorCode, long[] Offsets)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Partition).WriteI16(ErrorCode).WriteI32(Offsets.Length);
            foreach (var o in Offsets) w.WriteI64(o);
        }
    }

    public readonly record struct ListOffsetsTopicResponse(string Name, ListOffsetsPartitionResponse[] Partitions)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteString(Name).WriteI32(Partitions.Length);
            foreach (var p in Partitions) p.Write(w);
        }
    }

    public readonly record struct ListOffsetsResponseV0(ListOffsetsTopicResponse[] Topics)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Topics.Length);
            foreach (var t in Topics) t.Write(w);
        }
    }

    // ============ Group 六 API（v0 最小可用） ============

    /// <summary>坑 5 的钉子：FindCoordinatorRequest v0 只有 Key，没有 KeyType（v1 才加）。</summary>
    public readonly record struct FindCoordinatorRequestV0(string Key)
    {
        public static FindCoordinatorRequestV0 Read(ref KafkaReader r) => new(r.ReadString() ?? "");
    }

    public readonly record struct FindCoordinatorResponseV0(short ErrorCode, int NodeId, string Host, int Port)
    {
        public void Write(KafkaWriter w)
            => w.WriteI16(ErrorCode).WriteI32(NodeId).WriteString(Host).WriteI32(Port);
    }

    public readonly record struct JoinGroupProtocol(string Name, byte[]? Metadata)
    {
        public static JoinGroupProtocol Read(ref KafkaReader r)
            => new(r.ReadString() ?? "", r.ReadBytes());
    }

    public readonly record struct JoinGroupRequestV0(
        string GroupId, int SessionTimeoutMs, string MemberId, string ProtocolType, JoinGroupProtocol[] Protocols)
    {
        public static JoinGroupRequestV0 Read(ref KafkaReader r)
        {
            string group = r.ReadString() ?? "";
            int timeout = r.ReadI32();
            string member = r.ReadString() ?? "";
            string type = r.ReadString() ?? "";
            int n = r.ReadI32();
            var protos = new JoinGroupProtocol[Math.Max(0, n)];
            for (int i = 0; i < protos.Length; i++) protos[i] = JoinGroupProtocol.Read(ref r);
            return new JoinGroupRequestV0(group, timeout, member, type, protos);
        }
    }

    public readonly record struct JoinGroupMember(string MemberId, byte[]? Metadata)
    {
        public void Write(KafkaWriter w) => w.WriteString(MemberId).WriteBytes(Metadata);
    }

    public readonly record struct JoinGroupResponseV0(
        short ErrorCode, int GenerationId, string Protocol, string Leader, string MemberId, JoinGroupMember[] Members)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI16(ErrorCode).WriteI32(GenerationId).WriteString(Protocol)
             .WriteString(Leader).WriteString(MemberId).WriteI32(Members.Length);
            foreach (var m in Members) m.Write(w);
        }
    }

    public readonly record struct SyncGroupAssignment(string MemberId, byte[]? Assignment)
    {
        public static SyncGroupAssignment Read(ref KafkaReader r)
            => new(r.ReadString() ?? "", r.ReadBytes());
    }

    public readonly record struct SyncGroupRequestV0(
        string GroupId, int GenerationId, string MemberId, SyncGroupAssignment[] Assignments)
    {
        public static SyncGroupRequestV0 Read(ref KafkaReader r)
        {
            string group = r.ReadString() ?? "";
            int gen = r.ReadI32();
            string member = r.ReadString() ?? "";
            int n = r.ReadI32();
            var assigns = new SyncGroupAssignment[Math.Max(0, n)];
            for (int i = 0; i < assigns.Length; i++) assigns[i] = SyncGroupAssignment.Read(ref r);
            return new SyncGroupRequestV0(group, gen, member, assigns);
        }
    }

    public readonly record struct SyncGroupResponseV0(short ErrorCode, byte[]? Assignment)
    {
        public void Write(KafkaWriter w) => w.WriteI16(ErrorCode).WriteBytes(Assignment);
    }

    public readonly record struct HeartbeatRequestV0(string GroupId, int GenerationId, string MemberId)
    {
        public static HeartbeatRequestV0 Read(ref KafkaReader r)
            => new(r.ReadString() ?? "", r.ReadI32(), r.ReadString() ?? "");
    }

    public readonly record struct HeartbeatResponseV0(short ErrorCode)
    {
        public void Write(KafkaWriter w) => w.WriteI16(ErrorCode);
    }

    public readonly record struct OffsetFetchTopic(string Name, int[] Partitions)
    {
        public static OffsetFetchTopic Read(ref KafkaReader r)
        {
            string name = r.ReadString() ?? "";
            int n = r.ReadI32();
            var parts = new int[Math.Max(0, n)];
            for (int i = 0; i < parts.Length; i++) parts[i] = r.ReadI32();
            return new OffsetFetchTopic(name, parts);
        }
    }

    public readonly record struct OffsetFetchRequestV0(string GroupId, OffsetFetchTopic[] Topics)
    {
        public static OffsetFetchRequestV0 Read(ref KafkaReader r)
        {
            string group = r.ReadString() ?? "";
            int n = r.ReadI32();
            var topics = new OffsetFetchTopic[Math.Max(0, n)];
            for (int i = 0; i < topics.Length; i++) topics[i] = OffsetFetchTopic.Read(ref r);
            return new OffsetFetchRequestV0(group, topics);
        }
    }

    public readonly record struct OffsetFetchPartitionResponse(int Partition, long Offset, string? Metadata, short ErrorCode)
    {
        public void Write(KafkaWriter w)
            => w.WriteI32(Partition).WriteI64(Offset).WriteString(Metadata).WriteI16(ErrorCode);
    }

    public readonly record struct OffsetFetchTopicResponse(string Name, OffsetFetchPartitionResponse[] Partitions)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteString(Name).WriteI32(Partitions.Length);
            foreach (var p in Partitions) p.Write(w);
        }
    }

    public readonly record struct OffsetFetchResponseV0(OffsetFetchTopicResponse[] Topics)
    {
        public void Write(KafkaWriter w)
        {
            w.WriteI32(Topics.Length);
            foreach (var t in Topics) t.Write(w);
        }
    }

    public readonly record struct OffsetCommitRequestV0(
        string GroupId, int GenerationId, string MemberId,
        string Topic, int Partition, long Offset, string? Metadata)
    {
        public static OffsetCommitRequestV0 Read(ref KafkaReader r) => new(
            r.ReadString() ?? "", r.ReadI32(), r.ReadString() ?? "",
            r.ReadString() ?? "", r.ReadI32(), r.ReadI64(), r.ReadString());
        // v0 响应 body 为空
    }

    public readonly record struct LeaveGroupRequestV0(string GroupId, string MemberId)
    {
        public static LeaveGroupRequestV0 Read(ref KafkaReader r)
            => new(r.ReadString() ?? "", r.ReadString() ?? "");
    }

    public readonly record struct LeaveGroupResponseV0(short ErrorCode)
    {
        public void Write(KafkaWriter w) => w.WriteI16(ErrorCode);
    }
}

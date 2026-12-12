using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using WireSpike;
using static WireSpike.KafkaProtocol;

// 基准直接链接 spike 的 KafkaCodec.cs / KafkaProtocol.cs（见 csproj）——
// 测的是真实生产代码，不维护第二份简化实现。
[MemoryDiagnoser]
[WarmupCount(3)]
[IterationCount(5)]
public class ProduceParseBench
{
    private byte[] _frame = [];

    [Params(1024, 16 * 1024)]
    public int PayloadSize { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var body = new List<byte>();
        void I16(short v) { body.Add((byte)(v >> 8)); body.Add((byte)v); }
        void I32(int v) { body.Add((byte)(v >> 24)); body.Add((byte)(v >> 16)); body.Add((byte)(v >> 8)); body.Add((byte)v); }
        I16(1); I32(5000); I32(1);                       // acks, timeout, 1 topic
        I16(8); body.AddRange("spike-t1"u8.ToArray());   // topic name
        I32(1); I32(0); I32(PayloadSize); body.AddRange(new byte[PayloadSize]); // 1 partition, records
        _frame = body.ToArray();
    }

    /// <summary>真实 spike 的 parse：ProduceRequestV0.Read + KafkaReader 的 Ensure 边界检查 + 零拷贝 Records。</summary>
    [Benchmark(Baseline = true, Description = "真实 parse (零拷贝, 带边界检查)")]
    public ProduceRequestV0 ParseReal()
    {
        var r = new KafkaReader(_frame);
        return ProduceRequestV0.Read(ref r);
    }

    /// <summary>spike 实际存日志做的事：parse 零拷贝，然后 Records.ToArray() 拷一次。</summary>
    [Benchmark(Description = "真实 parse + 存前拷一次")]
    public byte[] ParseRealThenCopyToStore()
    {
        var r = new KafkaReader(_frame);
        var req = ProduceRequestV0.Read(ref r);
        return req.Topics[0].Partitions[0].Records.ToArray();
    }
}

/// <summary>用真实 KafkaReader 量边界检查——无法从真实代码移除 Ensure，改用不同读次数看边际成本。</summary>
[MemoryDiagnoser]
public class GuardBench
{
    private byte[] _buf = new byte[128];

    [GlobalSetup]
    public void Setup() => Random.Shared.NextBytes(_buf);

    [Benchmark(Baseline = true, Description = "真实 Reader 读 4 字段")]
    public int Read4()
    {
        var r = new KafkaReader(_buf);
        return r.ReadI16() + r.ReadI32() + r.ReadI16() + r.ReadI32();
    }

    [Benchmark(Description = "真实 Reader 读 8 字段")]
    public int Read8()
    {
        var r = new KafkaReader(_buf);
        return r.ReadI16() + r.ReadI32() + r.ReadI16() + r.ReadI32()
             + r.ReadI16() + r.ReadI32() + r.ReadI16() + r.ReadI32();
    }
}

public static class Program
{
    public static void Main(string[] args)
        => BenchmarkSwitcher.FromTypes([typeof(ProduceParseBench), typeof(GuardBench), typeof(BoundsBench)]).Run(args);
}

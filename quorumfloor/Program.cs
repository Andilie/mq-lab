using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Intrinsics.X86;

const int MsgBytes = 1024;
const int MsgsPerBatch = 512;
const int Payload = MsgBytes * MsgsPerBatch;   // 524288
const int Frame = Payload + 4;                 // 长度前缀 + payload
const int Batches = 2000;
const int Warmup = 50;

var dir = Path.Combine(AppContext.BaseDirectory, "data");
Directory.CreateDirectory(dir);

// 模拟"网络解析器吐出来的 batch"：长度前缀 + 两段 payload，共 3 段，物理不连续
Memory<byte> head = new byte[4];
BinaryPrimitives.WriteInt32LittleEndian(head.Span, Payload);
Memory<byte> partA = new byte[Payload / 2];
Memory<byte> partB = new byte[Payload - Payload / 2];
Random.Shared.NextBytes(partA.Span);
Random.Shared.NextBytes(partB.Span);

var seg0 = new Seg(head);
var seg1 = seg0.Append(partA);
var seg2 = seg1.Append(partB);

var sendRented = ArrayPool<byte>.Shared.Rent(Frame);
Memory<byte> sendBuf = sendRented;
Memory<byte> ack1 = new byte[1];
Memory<byte> ack2 = new byte[1];

Assemble(seg0, seg2, sendBuf.Span);
Console.WriteLine("真实写路径：ReadOnlySequence(3 段) → 池化缓冲 → CRC32C → socket");
Console.WriteLine($"batch = {MsgsPerBatch} × {MsgBytes}B = {Payload / 1024} KB，轮次 {Batches}，follower 2");
Console.WriteLine();

var a = await Run(7311, 7312, false);
Show("A 页缓存（follower 写进 page cache 即 ack）", a);
var b = await Run(7313, 7314, true);
Show("B 落盘（follower fsync 后 ack）", b);

Console.WriteLine($"fsync 增量  多数派 p50 +{b.MinP50 - a.MinP50:F3} ms  p99 +{b.MinP99 - a.MinP99:F3} ms");
Console.WriteLine($"            全部   p50 +{b.MaxP50 - a.MaxP50:F3} ms  p99 +{b.MaxP99 - a.MaxP99:F3} ms");
Console.WriteLine($"（校验位 {Crc32C(sendBuf.Span.Slice(4, Payload)):X8}，仅确认 CRC 真的算过了）");

ArrayPool<byte>.Shared.Return(sendRented);

// ---------- 以下为本地函数与类型 ----------

async Task<Res> Run(int port1, int port2, bool fsync)
{
    var l1 = new TcpListener(IPAddress.Loopback, port1);
    var l2 = new TcpListener(IPAddress.Loopback, port2);
    l1.Start(); l2.Start();

    var p1 = Path.Combine(dir, $"f{port1}.log");
    var p2 = Path.Combine(dir, $"f{port2}.log");

    // follower：一次完整读帧 → 写盘（可选 fsync）→ 回 1 字节 ack
    async Task Serve(TcpListener l, string path)
    {
        try
        {
            using var cli = await l.AcceptTcpClientAsync();
            cli.NoDelay = true;
            var ns = cli.GetStream();
            var rentedBuf = ArrayPool<byte>.Shared.Rent(Frame);
            Memory<byte> buf = rentedBuf;
            try
            {
                await using var f = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
                while (true)
                {
                    await ns.ReadExactlyAsync(buf[..4]);
                    int len = BinaryPrimitives.ReadInt32LittleEndian(buf.Span[..4]);
                    if (len <= 0 || len > Payload) break;
                    await ns.ReadExactlyAsync(buf.Slice(4, len));
                    f.Write(buf.Span.Slice(4, len));          // 池化缓冲直接落盘，不经 ToArray
                    if (fsync) f.Flush(true);
                    ns.WriteByte(1);
                }
            }
            finally { ArrayPool<byte>.Shared.Return(rentedBuf); }
        }
        catch { }
    }

    var t1 = Serve(l1, p1);
    var t2 = Serve(l2, p2);

    using var c1 = new TcpClient("127.0.0.1", port1) { NoDelay = true };
    using var c2 = new TcpClient("127.0.0.1", port2) { NoDelay = true };
    var s1 = c1.GetStream();
    var s2 = c2.GetStream();

    for (int i = 0; i < Warmup; i++)
    {
        Assemble(seg0, seg2, sendBuf.Span);
        _ = Crc32C(sendBuf.Span.Slice(4, Payload));
        var w1 = AckAsync(s1, ack1);
        var w2 = AckAsync(s2, ack2);
        s1.Write(sendBuf.Span.Slice(0, Frame));
        s2.Write(sendBuf.Span.Slice(0, Frame));
        await w1; await w2;
    }

    var latMin = new double[Batches];   // 先到的那一个 ack = 多数派语义
    var latMax = new double[Batches];   // 两个都到 = acks=all 语义
    double copyTicks = 0, crcTicks = 0;
    uint sink = 0;

    var wall = Stopwatch.StartNew();
    for (int i = 0; i < Batches; i++)
    {
        long c0 = Stopwatch.GetTimestamp();
        Assemble(seg0, seg2, sendBuf.Span);
        long c1t = Stopwatch.GetTimestamp();
        sink ^= Crc32C(sendBuf.Span.Slice(4, Payload));
        long c2t = Stopwatch.GetTimestamp();

        long t0 = Stopwatch.GetTimestamp();
        var r1 = AckAsync(s1, ack1);        // 先挂读，再发，避免读启动晚于发送的偏差
        var r2 = AckAsync(s2, ack2);
        s1.Write(sendBuf.Span.Slice(0, Frame));
        s2.Write(sendBuf.Span.Slice(0, Frame));
        long a1 = await r1;
        long a2 = await r2;

        latMin[i] = (Math.Min(a1, a2) - t0) * 1000.0 / Stopwatch.Frequency;
        latMax[i] = (Math.Max(a1, a2) - t0) * 1000.0 / Stopwatch.Frequency;
        copyTicks += c1t - c0;
        crcTicks += c2t - c1t;
    }
    wall.Stop();

    if (sink == 0xDEAD_BEEF) Console.WriteLine("(unreachable, keeps CRC live)");

    s1.Close(); s2.Close();
    l1.Stop(); l2.Stop();
    try { await Task.WhenAll(t1, t2); } catch { }
    foreach (var p in new[] { p1, p2 }) { try { File.Delete(p); } catch { } }

    double usPerTick = 1_000_000.0 / Stopwatch.Frequency;
    return new Res(
        Pct(latMin, 0.50), Pct(latMin, 0.99),
        Pct(latMax, 0.50), Pct(latMax, 0.99),
        Batches * (double)MsgsPerBatch / wall.Elapsed.TotalSeconds,
        copyTicks * usPerTick / Batches,
        crcTicks * usPerTick / Batches);
}

static void Show(string label, Res r)
{
    Console.WriteLine(label);
    Console.WriteLine($"   多数派（先到 1 个 ack）  p50 {r.MinP50,7:F3} ms   p99 {r.MinP99,7:F3} ms");
    Console.WriteLine($"   全部  （等 2 个 ack）    p50 {r.MaxP50,7:F3} ms   p99 {r.MaxP99,7:F3} ms");
    Console.WriteLine($"   吞吐 {r.MsgPerSec,10:N0} msg/s | 拼接 {r.CopyUs,5:F1} µs | CRC {r.CrcUs,5:F1} µs");
    Console.WriteLine();
}

// 把非连续 Sequence 拼进池化缓冲——真实 append 前必做的一步
static void Assemble(Seg first, Seg last, Span<byte> dest)
{
    var seq = new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
    seq.CopyTo(dest.Slice(0, (int)seq.Length));
}

static async ValueTask<long> AckAsync(NetworkStream ns, Memory<byte> one)
{
    await ns.ReadExactlyAsync(one);
    return Stopwatch.GetTimestamp();
}

static double Pct(double[] v, double q)
{
    var c = (double[])v.Clone();
    Array.Sort(c);
    return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
}

static uint Crc32C(ReadOnlySpan<byte> data)
{
    if (!Sse42.IsSupported) return 0;
    uint crc = 0xFFFF_FFFFu;
    int i = 0;
    if (Sse42.X64.IsSupported)
    {
        for (; i + 8 <= data.Length; i += 8)
            crc = (uint)Sse42.X64.Crc32(crc, BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(i, 8)));
    }
    for (; i < data.Length; i++)
        crc = Sse42.Crc32(crc, data[i]);
    return ~crc;
}

record Res(double MinP50, double MinP99, double MaxP50, double MaxP99, double MsgPerSec, double CopyUs, double CrcUs);

sealed class Seg : ReadOnlySequenceSegment<byte>
{
    public Seg(ReadOnlyMemory<byte> m) => Memory = m;

    public Seg Append(ReadOnlyMemory<byte> m)
    {
        var s = new Seg(m) { RunningIndex = RunningIndex + Memory.Length };
        Next = s;
        return s;
    }
}

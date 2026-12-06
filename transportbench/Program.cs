using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Intrinsics.X86;

const int Payload = 512 * 1024;
const int Frame = Payload + 4;
const int N = 2000;
const int Warm = 40;

var dir = Path.Combine(AppContext.BaseDirectory, "data");
Directory.CreateDirectory(dir);

Memory<byte> head = new byte[4];
BinaryPrimitives.WriteInt32LittleEndian(head.Span, Payload);
Memory<byte> partA = new byte[Payload / 2];
Memory<byte> partB = new byte[Payload - Payload / 2];
Random.Shared.NextBytes(partA.Span);
Random.Shared.NextBytes(partB.Span);

var seg0 = new Seg(head);
var seg2 = seg0.Append(partA).Append(partB);

var sendRented = ArrayPool<byte>.Shared.Rent(Frame);
Memory<byte> sendBuf = sendRented;
Memory<byte> ack1 = new byte[1];
Memory<byte> ack2 = new byte[1];
Assemble(seg0, seg2, sendBuf.Span);

Console.WriteLine("每批 512 KB = 512 × 1KB 消息；计时覆盖「拼接 + CRC + 双发 + 等 2 个 ack」全过程");
Console.WriteLine($"轮次 {N}，预热 {Warm}");
Console.WriteLine();

var m0 = CpuOnly();
Show("M0  leader CPU（拼接 + CRC，无 IO）", m0);

var m1 = LocalDisk();
Show("M1  + 本地顺序写两份（无网络）", m1);

var p0 = await Tcp(7411, 7412, writeDisk: true, parallel: false);
Show("P0  + TCP 串行发送 + follower 写页缓存", p0);

var p1 = await Tcp(7421, 7422, writeDisk: true, parallel: true);
Show("P1  + TCP 并行发送 + follower 写页缓存", p1);

var p2 = await Tcp(7431, 7432, writeDisk: false, parallel: false);
Show("P2  + TCP 串行发送，follower 不写盘", p2);

Console.WriteLine();
Console.WriteLine($"网络往返 + 2 次 ack   = P2 − M0 ≈ {p2.Item1 - m0.Item1,6:F3} ms");
Console.WriteLine($"follower 写页缓存     = P0 − P2 ≈ {p0.Item1 - p2.Item1,6:F3} ms");
Console.WriteLine($"串行发两路的额外成本   = P0 − P1 ≈ {p0.Item1 - p1.Item1,6:F3} ms");
Console.WriteLine($"本地写两份的磁盘成本   = M1 − M0 ≈ {m1.Item1 - m0.Item1,6:F3} ms");

ArrayPool<byte>.Shared.Return(sendRented);
try { Directory.Delete(dir, true); } catch { }

// ---------------- 以下为本地函数 ----------------

(double, double) CpuOnly()
{
    uint sink = 0;
    for (int i = 0; i < Warm; i++) { Assemble(seg0, seg2, sendBuf.Span); sink ^= Crc32C(sendBuf.Span.Slice(4, Payload)); }
    var lat = new double[N];
    for (int i = 0; i < N; i++)
    {
        long t0 = Stopwatch.GetTimestamp();
        Assemble(seg0, seg2, sendBuf.Span);
        sink ^= Crc32C(sendBuf.Span.Slice(4, Payload));
        lat[i] = Ms(t0);
    }
    if (sink == 0xDEAD_BEEF) Console.Write("");
    return (Pct(lat, 0.50), Pct(lat, 0.99));
}

(double, double) LocalDisk()
{
    using var f1 = new FileStream(Path.Combine(dir, "m1a.log"), FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
    using var f2 = new FileStream(Path.Combine(dir, "m1b.log"), FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
    for (int i = 0; i < Warm; i++)
    {
        Assemble(seg0, seg2, sendBuf.Span);
        f1.Write(sendBuf.Span.Slice(4, Payload));
        f2.Write(sendBuf.Span.Slice(4, Payload));
    }
    var lat = new double[N];
    for (int i = 0; i < N; i++)
    {
        long t0 = Stopwatch.GetTimestamp();
        Assemble(seg0, seg2, sendBuf.Span);
        _ = Crc32C(sendBuf.Span.Slice(4, Payload));
        f1.Write(sendBuf.Span.Slice(4, Payload));
        f2.Write(sendBuf.Span.Slice(4, Payload));
        lat[i] = Ms(t0);
    }
    return (Pct(lat, 0.50), Pct(lat, 0.99));
}

async Task<(double, double)> Tcp(int pa, int pb, bool writeDisk, bool parallel)
{
    var l1 = new TcpListener(IPAddress.Loopback, pa);
    var l2 = new TcpListener(IPAddress.Loopback, pb);
    l1.Start(); l2.Start();
    var fa = Path.Combine(dir, $"t{pa}.log");
    var fb = Path.Combine(dir, $"t{pb}.log");

    async Task Serve(TcpListener l, string path)
    {
        try
        {
            using var cli = await l.AcceptTcpClientAsync();
            cli.NoDelay = true;
            cli.ReceiveBufferSize = 1 << 20;
            var ns = cli.GetStream();
            var rentedBuf = ArrayPool<byte>.Shared.Rent(Frame);
            Memory<byte> buf = rentedBuf;
            FileStream? f = writeDisk ? new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20) : null;
            try
            {
                while (true)
                {
                    await ns.ReadExactlyAsync(buf[..4]);
                    int len = BinaryPrimitives.ReadInt32LittleEndian(buf.Span[..4]);
                    if (len <= 0 || len > Payload) break;
                    await ns.ReadExactlyAsync(buf.Slice(4, len));
                    if (f is not null) f.Write(buf.Span.Slice(4, len));
                    ns.WriteByte(1);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rentedBuf);
                if (f is not null) await f.DisposeAsync();
            }
        }
        catch { }
    }

    var t1 = Serve(l1, fa);
    var t2 = Serve(l2, fb);

    using var c1 = new TcpClient("127.0.0.1", pa) { NoDelay = true, SendBufferSize = 1 << 20 };
    using var c2 = new TcpClient("127.0.0.1", pb) { NoDelay = true, SendBufferSize = 1 << 20 };
    var s1 = c1.GetStream();
    var s2 = c2.GetStream();
    var lat = new double[N];

    async ValueTask<long> Ack(NetworkStream ns, Memory<byte> b)
    {
        await ns.ReadExactlyAsync(b);
        return Stopwatch.GetTimestamp();
    }

    async ValueTask One()
    {
        Assemble(seg0, seg2, sendBuf.Span);
        _ = Crc32C(sendBuf.Span.Slice(4, Payload));
        var r1 = Ack(s1, ack1);
        var r2 = Ack(s2, ack2);
        if (parallel)
        {
            var w1 = s1.WriteAsync(sendBuf.Slice(0, Frame)).AsTask();
            var w2 = s2.WriteAsync(sendBuf.Slice(0, Frame)).AsTask();
            await Task.WhenAll(w1, w2);
        }
        else
        {
            s1.Write(sendBuf.Span.Slice(0, Frame));
            s2.Write(sendBuf.Span.Slice(0, Frame));
        }
        await r1;
        await r2;
    }

    for (int i = 0; i < Warm; i++) await One();
    for (int i = 0; i < N; i++)
    {
        long t0 = Stopwatch.GetTimestamp();
        await One();
        lat[i] = Ms(t0);
    }

    s1.Close(); s2.Close();
    l1.Stop(); l2.Stop();
    try { await Task.WhenAll(t1, t2); } catch { }
    foreach (var p in new[] { fa, fb }) { try { File.Delete(p); } catch { } }

    return (Pct(lat, 0.50), Pct(lat, 0.99));
}

static void Show(string label, (double p50, double p99) r)
{
    double mbs = (Payload / 1048576.0) / (r.p50 / 1000.0);
    Console.WriteLine($"{label,-40} p50 {r.p50,6:F3} ms   p99 {r.p99,6:F3} ms   等效 {mbs,7:N0} MB/s/路");
}

static void Assemble(Seg first, Seg last, Span<byte> dest)
{
    var seq = new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
    seq.CopyTo(dest.Slice(0, (int)seq.Length));
}

static double Ms(long t0) => (Stopwatch.GetTimestamp() - t0) * 1000.0 / Stopwatch.Frequency;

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
    for (; i < data.Length; i++) crc = Sse42.Crc32(crc, data[i]);
    return ~crc;
}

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

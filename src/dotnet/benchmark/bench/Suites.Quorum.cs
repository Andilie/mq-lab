using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

static partial class Suites
{
    // ==================== 5) 复制提交语义（quorum 下界） ====================

    public static async Task<List<Case>> Quorum()
    {
        var res = new List<Case>();

        // 三档批大小：大吞吐 / Kafka 默认 batch.size / 单条消息
        res.AddRange(await One("512KB/批", 7781, fsync: false, batches: 300, warm: 15, frame: 512 * 1024));
        res.AddRange(await One("512KB/批", 7783, fsync: true, batches: 300, warm: 15, frame: 512 * 1024));

        res.AddRange(await One("16KB/批", 7791, fsync: false, batches: 2000, warm: 50, frame: 16 * 1024));
        res.AddRange(await One("16KB/批", 7793, fsync: true, batches: 1000, warm: 20, frame: 16 * 1024));

        res.AddRange(await One("1KB/批", 7801, fsync: false, batches: 20000, warm: 200, frame: 1024));
        res.AddRange(await One("1KB/批", 7803, fsync: true, batches: 3000, warm: 50, frame: 1024));

        return res;
    }

    static async Task<List<Case>> One(string sizeLabel, int port, bool fsync, int batches, int warm, int frame)
    {
        Memory<byte> head = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(head.Span, frame);
        Memory<byte> partA = new byte[frame / 2];
        Memory<byte> partB = new byte[frame - frame / 2];
        Random.Shared.NextBytes(partA.Span);
        Random.Shared.NextBytes(partB.Span);

        var seg0 = new Seg(head);
        var segLast = seg0.Append(partA).Append(partB);
        var sendRented = ArrayPool<byte>.Shared.Rent(frame + 4);

        var p1 = Path.Combine(Common.DataDir, $"q{port}a.log");
        var p2 = Path.Combine(Common.DataDir, $"q{port}b.log");
        var l1 = new TcpListener(IPAddress.Loopback, port);
        var l2 = new TcpListener(IPAddress.Loopback, port + 200);
        l1.Start(); l2.Start();

        async Task Serve(TcpListener l, string path)
        {
            try
            {
                using var cli = await l.AcceptTcpClientAsync();
                cli.NoDelay = true;
                cli.ReceiveBufferSize = 1 << 20;
                var ns = cli.GetStream();
                var rented = ArrayPool<byte>.Shared.Rent(frame + 4);
                Memory<byte> buf = rented;
                await using var f = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
                try
                {
                    while (true)
                    {
                        await ns.ReadExactlyAsync(buf[..4]);
                        int len = BinaryPrimitives.ReadInt32LittleEndian(buf.Span[..4]);
                        if (len <= 0 || len > frame) break;
                        await ns.ReadExactlyAsync(buf.Slice(4, len));
                        f.Write(buf.Span.Slice(4, len));
                        if (fsync) f.Flush(true);
                        ns.WriteByte(1);
                    }
                }
                finally { ArrayPool<byte>.Shared.Return(rented); }
            }
            catch { }
        }

        var t1 = Serve(l1, p1);
        var t2 = Serve(l2, p2);

        using var c1 = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
        using var c2 = new TcpClient("127.0.0.1", port + 200) { NoDelay = true, SendBufferSize = 1 << 20 };
        var s1 = c1.GetStream();
        var s2 = c2.GetStream();
        Memory<byte> ack1 = new byte[1];
        Memory<byte> ack2 = new byte[1];

        async ValueTask<long> Ack(NetworkStream ns, Memory<byte> b)
        {
            await ns.ReadExactlyAsync(b);
            return Stopwatch.GetTimestamp();
        }

        async ValueTask<(long min, long max)> Round()
        {
            Assemble(seg0, segLast, sendRented);
            _ = Crc32C(sendRented.AsSpan(4, frame));

            long t0 = Stopwatch.GetTimestamp();
            var r1 = Ack(s1, ack1);
            var r2 = Ack(s2, ack2);
            s1.Write(sendRented.AsSpan(0, frame + 4));
            s2.Write(sendRented.AsSpan(0, frame + 4));
            long x1 = await r1;
            long x2 = await r2;
            return (Math.Min(x1, x2) - t0, Math.Max(x1, x2) - t0);
        }

        try
        {
            for (int i = 0; i < warm; i++) await Round();

            var latMin = new double[batches];
            var latMax = new double[batches];
            long sumMinTicks = 0, sumMaxTicks = 0;
            for (int i = 0; i < batches; i++)
            {
                var (mn, mx) = await Round();
                sumMinTicks += mn;
                sumMaxTicks += mx;
                latMin[i] = mn * 1e9 / Stopwatch.Frequency;
                latMax[i] = mx * 1e9 / Stopwatch.Frequency;
            }

            // 吞吐必须按各自的 ack 成本算：多数派用先到 ack 的累计耗时，
            // 全部用后到 ack 的累计耗时。原实现拿墙钟时间（含等最慢副本）
            // 同时贴给两行，导致多数派吞吐被低估。
            // 口径与 pipeline 套件一致：只算 ack 往返，不含拼装时间。
            double secMin = sumMinTicks / (double)Stopwatch.Frequency;
            double secMax = sumMaxTicks / (double)Stopwatch.Frequency;
            double mbpsMin = batches * (frame / 1048576.0) / secMin;
            double mbpsMax = batches * (frame / 1048576.0) / secMax;
            double msgsMin = batches * (frame / 1024.0) / secMin;   // 按 1KB 消息折算
            double msgsMax = batches * (frame / 1024.0) / secMax;

            string mode = fsync ? "落盘" : "页缓存";
            return new List<Case>
            {
                Case.From("quorum", $"{sizeLabel} {mode} 多数派", latMin, 0, 0,
                          ("MBps", mbpsMin), ("msg/s", msgsMin)),
                Case.From("quorum", $"{sizeLabel} {mode} 全部", latMax, 0, 0,
                          ("MBps", mbpsMax), ("msg/s", msgsMax)),
            };
        }
        finally
        {
            s1.Close(); s2.Close();
            l1.Stop(); l2.Stop();
            try { await Task.WhenAll(t1, t2); } catch { }
            ArrayPool<byte>.Shared.Return(sendRented);
            Common.TryDelete(p1);
            Common.TryDelete(p2);
        }
    }
}

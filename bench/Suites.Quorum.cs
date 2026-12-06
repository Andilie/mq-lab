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
        var head = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(head, frame);
        var partA = new byte[frame / 2];
        var partB = new byte[frame - frame / 2];
        Random.Shared.NextBytes(partA);
        Random.Shared.NextBytes(partB);

        var seg0 = new Seg(head);
        var segLast = seg0.Append(partA).Append(partB);
        var sendBuf = ArrayPool<byte>.Shared.Rent(frame + 4);
        Assemble(seg0, segLast, sendBuf);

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
                var buf = ArrayPool<byte>.Shared.Rent(frame + 4);
                await using var f = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
                try
                {
                    while (true)
                    {
                        await ns.ReadExactlyAsync(buf.AsMemory(0, 4));
                        int len = BinaryPrimitives.ReadInt32LittleEndian(buf.AsSpan(0, 4));
                        if (len <= 0 || len > frame) break;
                        await ns.ReadExactlyAsync(buf.AsMemory(4, len));
                        f.Write(buf.AsSpan(4, len));
                        if (fsync) f.Flush(true);
                        ns.WriteByte(1);
                    }
                }
                finally { ArrayPool<byte>.Shared.Return(buf); }
            }
            catch { }
        }

        var t1 = Serve(l1, p1);
        var t2 = Serve(l2, p2);

        using var c1 = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
        using var c2 = new TcpClient("127.0.0.1", port + 200) { NoDelay = true, SendBufferSize = 1 << 20 };
        var s1 = c1.GetStream();
        var s2 = c2.GetStream();
        var ack1 = new byte[1];
        var ack2 = new byte[1];

        async ValueTask<long> Ack(NetworkStream ns, byte[] b)
        {
            await ns.ReadExactlyAsync(b.AsMemory(0, 1));
            return Stopwatch.GetTimestamp();
        }

        async ValueTask<(long min, long max)> Round()
        {
            Assemble(seg0, segLast, sendBuf);
            _ = Crc32C(sendBuf.AsSpan(4, frame));

            long t0 = Stopwatch.GetTimestamp();
            var r1 = Ack(s1, ack1);
            var r2 = Ack(s2, ack2);
            s1.Write(sendBuf.AsSpan(0, frame + 4));
            s2.Write(sendBuf.AsSpan(0, frame + 4));
            long x1 = await r1;
            long x2 = await r2;
            return (Math.Min(x1, x2) - t0, Math.Max(x1, x2) - t0);
        }

        try
        {
            for (int i = 0; i < warm; i++) await Round();

            var latMin = new double[batches];
            var latMax = new double[batches];
            var sw = Stopwatch.StartNew();
            for (int i = 0; i < batches; i++)
            {
                var (mn, mx) = await Round();
                latMin[i] = mn * 1e9 / Stopwatch.Frequency;
                latMax[i] = mx * 1e9 / Stopwatch.Frequency;
            }
            sw.Stop();

            double mbps = batches * (frame / 1048576.0) / sw.Elapsed.TotalSeconds;
            double msgsPerSec = batches * (frame / 1024.0) / sw.Elapsed.TotalSeconds;   // 按 1KB 消息折算

            string mode = fsync ? "落盘" : "页缓存";
            return new List<Case>
            {
                Case.From("quorum", $"{sizeLabel} {mode} 多数派", latMin, 0, 0,
                          ("MBps", mbps), ("msg/s", msgsPerSec)),
                Case.From("quorum", $"{sizeLabel} {mode} 全部", latMax, 0, 0,
                          ("MBps", mbps), ("msg/s", msgsPerSec)),
            };
        }
        finally
        {
            s1.Close(); s2.Close();
            l1.Stop(); l2.Stop();
            try { await Task.WhenAll(t1, t2); } catch { }
            ArrayPool<byte>.Shared.Return(sendBuf);
            Common.TryDelete(p1);
            Common.TryDelete(p2);
        }
    }
}

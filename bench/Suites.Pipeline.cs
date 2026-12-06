using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

static partial class Suites
{
    // ==================== 8) 复制 pipelining ====================

    public static async Task<List<Case>> Pipeline()
    {
        var res = new List<Case>();

        foreach (int w in new[] { 1, 4, 16, 64, 256 })
            res.Add(await One("1KB", 1024, w, batches: 3000, warm: 200));

        foreach (int w in new[] { 1, 4, 16, 64 })
            res.Add(await One("16KB", 16 * 1024, w, batches: 2000, warm: 100));

        return res;
    }

    static async Task<Case> One(string sizeLabel, int frame, int window, int batches, int warm)
    {
        int port = 7810 + window + (frame == 1024 ? 0 : 100);
        int total = warm + batches;

        Memory<byte> head = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(head.Span, frame);
        Memory<byte> payload = new byte[frame];
        Random.Shared.NextBytes(payload.Span);

        var seg0 = new Seg(head);
        var segLast = seg0.Append(payload);
        var sendRented = ArrayPool<byte>.Shared.Rent(frame + 4);
        Assemble(seg0, segLast, sendRented);

        var p1 = Path.Combine(Common.DataDir, $"p{port}a.log");
        var p2 = Path.Combine(Common.DataDir, $"p{port}b.log");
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
                await using var f = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 16);
                try
                {
                    while (true)
                    {
                        await ns.ReadExactlyAsync(buf[..4]);
                        int len = BinaryPrimitives.ReadInt32LittleEndian(buf.Span[..4]);
                        if (len <= 0 || len > frame) break;
                        await ns.ReadExactlyAsync(buf.Slice(4, len));
                        f.Write(buf.Span.Slice(4, len));
                        ns.WriteByte(1);
                    }
                }
                finally { ArrayPool<byte>.Shared.Return(rented); }
            }
            catch { }
        }

        var t1 = Serve(l1, p1);
        var t2 = Serve(l2, p2);

        using var c1 = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 4 << 20 };
        using var c2 = new TcpClient("127.0.0.1", port + 200) { NoDelay = true, SendBufferSize = 4 << 20 };
        var s1 = c1.GetStream();
        var s2 = c2.GetStream();

        // 每批一个 TCS，按到达顺序配对（序号即批次序号）
        var done = new TaskCompletionSource<long>[total];
        for (int i = 0; i < total; i++)
            done[i] = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        int ackCursor = 0;
        var pumpTask = Task.Run(async () =>
        {
            Memory<byte> b = new byte[1];
            try
            {
                while (ackCursor < total)
                {
                    if (await s1.ReadAsync(b) <= 0) break;
                    done[ackCursor++].TrySetResult(Stopwatch.GetTimestamp());
                }
            }
            catch { }
            finally
            {
                while (ackCursor < total) done[ackCursor++].TrySetResult(Stopwatch.GetTimestamp());
            }
        });

        var sendTs = new long[total];

        void Send(int idx)
        {
            sendTs[idx] = Stopwatch.GetTimestamp();
            s1.Write(sendRented.AsSpan(0, frame + 4));
            s2.Write(sendRented.AsSpan(0, frame + 4));
        }

        try
        {
            int next = 0;
            for (int i = 0; i < window; i++) Send(next++);   // 预填

            long tBegin = 0, tEnd = 0;
            for (int i = 0; i < total; i++)
            {
                long at = await done[i].Task;                 // 等第 i 批的 ack
                if (i == warm) tBegin = at;                   // 预热结束
                tEnd = at;
                if (next < total) Send(next++);               // 补一格
                sendTs[i] = at - sendTs[i];                   // 复用为延迟（tick）
            }

            double sec = Math.Max(1e-9, (tEnd - tBegin) / (double)Stopwatch.Frequency);

            var lat = new double[batches];
            for (int i = 0; i < batches; i++)
                lat[i] = sendTs[warm + i] * 1e9 / Stopwatch.Frequency;

            double mbps = batches * (frame / 1048576.0) / sec;
            double msgsPerSec = batches * (frame / 1024.0) / sec;

            return Case.From("pipeline", $"{sizeLabel} 在途 {window}", lat, 0, 0,
                             ("MBps", mbps), ("msg/s", msgsPerSec));
        }
        finally
        {
            try { s1.Close(); s2.Close(); } catch { }
            l1.Stop(); l2.Stop();
            try { await Task.WhenAll(t1, t2, pumpTask); } catch { }
            ArrayPool<byte>.Shared.Return(sendRented);
            Common.TryDelete(p1);
            Common.TryDelete(p2);
        }
    }
}

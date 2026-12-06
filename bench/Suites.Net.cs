using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Intrinsics.X86;

static partial class Suites
{
    // ==================== 2) 传输成本分解 ====================

    public static async Task<List<Case>> Transport()
    {
        const int Batches = 400, Warm = 20;
        var res = new List<Case>();

        Memory<byte> head = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(head.Span, Frame);
        Memory<byte> partA = new byte[Frame / 2];
        Memory<byte> partB = new byte[Frame - Frame / 2];
        Random.Shared.NextBytes(partA.Span);
        Random.Shared.NextBytes(partB.Span);

        var seg0 = new Seg(head);
        var segLast = seg0.Append(partA).Append(partB);
        var sendRented = ArrayPool<byte>.Shared.Rent(Frame + 4);
        Memory<byte> sendBuf = sendRented;
        Assemble(seg0, segLast, sendBuf.Span);

        // M0：leader 侧 CPU（Sequence 拼接 + CRC）
        {
            var lat = new double[Batches];
            for (int i = 0; i < Warm; i++) { Assemble(seg0, segLast, sendBuf.Span); _ = Crc32C(sendBuf.Span.Slice(4, Frame)); }
            for (int i = 0; i < Batches; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                Assemble(seg0, segLast, sendBuf.Span);
                _ = Crc32C(sendBuf.Span.Slice(4, Frame));
                lat[i] = Common.Ns(t0);
            }
            res.Add(Case.From("transport", "M0 leader CPU（拼接 + CRC）", lat));
        }

        // M1：本地写两份（无网络）
        {
            var p1 = Path.Combine(Common.DataDir, "m1a.log");
            var p2 = Path.Combine(Common.DataDir, "m1b.log");
            var lat = new double[Batches];
            long o1 = 0, o2 = 0;
            try
            {
                using var h1 = File.OpenHandle(p1, FileMode.Create, FileAccess.Write, FileShare.None,
                                               FileOptions.None, (long)Frame * (Batches + Warm));
                using var h2 = File.OpenHandle(p2, FileMode.Create, FileAccess.Write, FileShare.None,
                                               FileOptions.None, (long)Frame * (Batches + Warm));
                for (int i = 0; i < Warm; i++)
                {
                    Assemble(seg0, segLast, sendBuf.Span);
                    RandomAccess.Write(h1, sendBuf.Span.Slice(4, Frame), o1); o1 += Frame;
                    RandomAccess.Write(h2, sendBuf.Span.Slice(4, Frame), o2); o2 += Frame;
                }
                for (int i = 0; i < Batches; i++)
                {
                    long t0 = Stopwatch.GetTimestamp();
                    Assemble(seg0, segLast, sendBuf.Span);
                    RandomAccess.Write(h1, sendBuf.Span.Slice(4, Frame), o1); o1 += Frame;
                    RandomAccess.Write(h2, sendBuf.Span.Slice(4, Frame), o2); o2 += Frame;
                    lat[i] = Common.Ns(t0);
                }
            }
            finally { Common.TryDelete(p1); Common.TryDelete(p2); }
            res.Add(Case.From("transport", "M1 + 本地写两份（无网络）", lat));
        }

        res.Add(await Tcp("P2 + TCP 串行发送（follower 不写盘）", 7751, writeDisk: false, parallel: false));
        res.Add(await Tcp("P0 + TCP 串行发送（follower 写页缓存）", 7752, writeDisk: true, parallel: false));
        res.Add(await Tcp("P1 + TCP 并行发送（follower 写页缓存）", 7753, writeDisk: true, parallel: true));

        ArrayPool<byte>.Shared.Return(sendRented);
        return res;

        async Task<Case> Tcp(string name, int port, bool writeDisk, bool parallel)
        {
            var fa = Path.Combine(Common.DataDir, $"t{port}a.log");
            var fb = Path.Combine(Common.DataDir, $"t{port}b.log");
            var l1 = new TcpListener(IPAddress.Loopback, port);
            var l2 = new TcpListener(IPAddress.Loopback, port + 100);
            l1.Start(); l2.Start();
            var lat = new double[Batches];

            async Task Serve(TcpListener l, string path)
            {
                try
                {
                    using var cli = await l.AcceptTcpClientAsync();
                    cli.NoDelay = true;
                    cli.ReceiveBufferSize = 1 << 20;
                    var ns = cli.GetStream();
                    var rentedBuf = ArrayPool<byte>.Shared.Rent(Frame + 4);
                    Memory<byte> buf = rentedBuf;
                    FileStream? f = writeDisk
                        ? new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20)
                        : null;
                    try
                    {
                        while (true)
                        {
                            await ns.ReadExactlyAsync(buf[..4]);
                            int len = BinaryPrimitives.ReadInt32LittleEndian(buf.Span[..4]);
                            if (len <= 0 || len > Frame) break;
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

            using var c1 = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
            using var c2 = new TcpClient("127.0.0.1", port + 100) { NoDelay = true, SendBufferSize = 1 << 20 };
            var s1 = c1.GetStream();
            var s2 = c2.GetStream();
            Memory<byte> ack1 = new byte[1];
            Memory<byte> ack2 = new byte[1];

            async ValueTask<long> Ack(NetworkStream ns, Memory<byte> b)
            {
                await ns.ReadExactlyAsync(b);
                return Stopwatch.GetTimestamp();
            }

            async ValueTask One()
            {
                Assemble(seg0, segLast, sendBuf.Span);
                _ = Crc32C(sendBuf.Span.Slice(4, Frame));

                var r1 = Ack(s1, ack1);
                var r2 = Ack(s2, ack2);
                if (parallel)
                {
                    var w1 = s1.WriteAsync(sendBuf[..(Frame + 4)]).AsTask();
                    var w2 = s2.WriteAsync(sendBuf[..(Frame + 4)]).AsTask();
                    await Task.WhenAll(w1, w2);
                }
                else
                {
                    s1.Write(sendBuf.Span[..(Frame + 4)]);
                    s2.Write(sendBuf.Span[..(Frame + 4)]);
                }
                await r1;
                await r2;
            }

            for (int i = 0; i < Warm; i++) await One();
            for (int i = 0; i < Batches; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                await One();
                lat[i] = Common.Ns(t0);
            }

            s1.Close(); s2.Close();
            l1.Stop(); l2.Stop();
            try { await Task.WhenAll(t1, t2); } catch { }
            Common.TryDelete(fa); Common.TryDelete(fb);

            return Case.From("transport", name, lat);
        }
    }

    static void Assemble(Seg first, Seg last, Span<byte> dest)
    {
        var seq = new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
        seq.CopyTo(dest.Slice(0, (int)seq.Length));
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

    // ==================== 3) Pipe 收包路径 ====================

    const int BigFrame = 512 * 1024, BigCount = 400;
    const int SmallFrame = 1024, SmallCount = 200_000;

    public static async Task<List<Case>> Pipe()
    {
        var res = new List<Case>();
        res.Add(await PipeCase("大批 512KB ReadExactly", 7761, BigFrame, BigCount, plain: true));
        res.Add(await PipeCase("大批 512KB Pipe", 7762, BigFrame, BigCount, plain: false));
        res.Add(await PipeCase("小帧 1KB ReadExactly", 7771, SmallFrame, SmallCount, plain: true));
        res.Add(await PipeCase("小帧 1KB Pipe", 7772, SmallFrame, SmallCount, plain: false));
        return res;
    }

    static async Task<Case> PipeCase(string name, int port, int frameBytes, int count, bool plain)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var l = new TcpListener(IPAddress.Loopback, port);
        l.Start();
        try
        {
            var server = Task.Run(() => plain
                ? ServePlain(l, count, frameBytes, cts.Token)
                : ServePipe(l, count, frameBytes, cts.Token));

            await Task.Delay(120);

            using var cli = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
            var s = cli.GetStream();

            var sw = Stopwatch.StartNew();
            await SendBlocks(s, frameBytes, count, cts.Token);
            cli.Client.Shutdown(SocketShutdown.Send);
            long got = await server;
            sw.Stop();

            double sec = sw.Elapsed.TotalSeconds;
            return new Case
            {
                Suite = "pipe",
                Name = name,
                Metrics = new Dictionary<string, double>
                {
                    ["frames_per_s"] = count / sec,
                    ["MBps"] = got / 1048576.0 / sec,
                    ["sec"] = sec,
                },
            };
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[pipe] {name} 失败: {e.GetType().Name}: {e.Message}");
            return Case.Error("pipe", name);
        }
        finally { l.Stop(); }
    }

    static async Task<long> ServePlain(TcpListener l, int count, int frameBytes, CancellationToken ct)
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var s = cli.GetStream();
        var rentedBuf = ArrayPool<byte>.Shared.Rent(frameBytes);
        Memory<byte> buf = rentedBuf;
        Memory<byte> head = new byte[4];
        try
        {
            long got = 0;
            for (int i = 0; i < count; i++)
            {
                await s.ReadExactlyAsync(head[..4], ct);
                int len = BinaryPrimitives.ReadInt32LittleEndian(head.Span);
                await s.ReadExactlyAsync(buf[..len], ct);
                got += len;
            }
            return got;
        }
        finally { ArrayPool<byte>.Shared.Return(rentedBuf); }
    }

    static async Task<long> ServePipe(TcpListener l, int count, int frameBytes, CancellationToken ct)
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var s = cli.GetStream();

        int seg = Math.Clamp(frameBytes, 64 * 1024, 512 * 1024);
        var pool = new FixedSegmentPool(seg, 256);
        var pipe = new Pipe(new PipeOptions(
            pool,
            pauseWriterThreshold: (long)seg * 16,
            resumeWriterThreshold: (long)seg * 8,
            minimumSegmentSize: seg,
            useSynchronizationContext: false));

        var pump = PumpAsync(s, pipe.Writer, seg, ct);
        var reader = pipe.Reader;
        long got = 0;
        int seen = 0;

        try
        {
            while (seen < count)
            {
                var res = await reader.ReadAsync(ct);
                var seq = res.Buffer;
                var sr = new SequenceReader<byte>(seq);

                while (seen < count)
                {
                    if (!sr.TryReadLittleEndian(out int len)) break;
                    if (sr.Remaining < len) { sr.Rewind(4); break; }
                    sr.Advance(len);
                    got += len;
                    seen++;
                }

                reader.AdvanceTo(sr.Position, seq.End);
                if (res.IsCompleted) break;
            }
        }
        finally
        {
            await reader.CompleteAsync();
            try { await pump; } catch { }
        }
        return got;
    }

    static async Task PumpAsync(NetworkStream s, PipeWriter w, int seg, CancellationToken ct)
    {
        try
        {
            while (true)
            {
                var mem = w.GetMemory(seg);
                int n = await s.ReadAsync(mem, ct);
                if (n == 0) break;
                w.Advance(n);
                var r = await w.FlushAsync(ct);
                if (r.IsCompleted) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch (SocketException) { }
        finally { await w.CompleteAsync(); }
    }

    static async Task SendBlocks(NetworkStream s, int frameBytes, int count, CancellationToken ct)
    {
        int perBlock = Math.Max(1, Math.Min(64, (512 * 1024) / (frameBytes + 4)));
        int blockBytes = perBlock * (frameBytes + 4);
        Memory<byte> block = new byte[blockBytes];
        Random.Shared.NextBytes(block.Span);
        for (int i = 0; i < perBlock; i++)
            BinaryPrimitives.WriteInt32LittleEndian(block.Span[(i * (frameBytes + 4))..], frameBytes);

        int done = 0;
        while (done < count)
        {
            int n = Math.Min(perBlock, count - done);
            await s.WriteAsync(block[..(n * (frameBytes + 4))], ct);
            done += n;
        }
    }
}

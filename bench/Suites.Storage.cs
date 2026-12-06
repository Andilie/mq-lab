using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.MemoryMappedFiles;
using System.Net;
using System.Net.Sockets;

static partial class Suites
{
    const int Frame = 512 * 1024;

    // ==================== 1) 缓冲区与内存池 ====================

    public static Task<List<Case>> Pool()
    {
        const int NPool = 2000, NAlloc = 500;
        Memory<byte> src = new byte[Frame];
        Random.Shared.NextBytes(src.Span);
        Memory<byte> pre = new byte[Frame];
        var res = new List<Case>();

        res.Add(Common.Measure("pool", "纯 Span 拷贝（无租用）", NPool,
            () => src.Span.CopyTo(pre.Span)));

        res.Add(Common.Measure("pool", "ArrayPool + Span 拷贝", NPool, () =>
        {
            var a = ArrayPool<byte>.Shared.Rent(Frame);
            src.Span.CopyTo(a.AsSpan(0, Frame));
            ArrayPool<byte>.Shared.Return(a);
        }));

        res.Add(Common.Measure("pool", "ArrayPool + Span Clear（只写不读）", NPool, () =>
        {
            var a = ArrayPool<byte>.Shared.Rent(Frame);
            var s = a.AsSpan(0, Frame);
            s.Clear();
            s[0] = 1;
            ArrayPool<byte>.Shared.Return(a);
        }));

        res.Add(Common.Measure("pool", "MemoryPool.Shared + Span 拷贝", NPool, () =>
        {
            using var o = MemoryPool<byte>.Shared.Rent(Frame);
            src.Span.CopyTo(o.Memory.Span);
        }));

        res.Add(Common.Measure("pool", "new byte[512KB] + Span 拷贝", NAlloc, () =>
        {
            var a = new byte[Frame];
            src.Span.CopyTo(a);
        }));

        return Task.FromResult(res);
    }

    // ==================== 4) mmap 直读日志区 ====================

    public static async Task<List<Case>> Mmap()
    {
        const int Count = 200;                      // 200 × 512 KB = 100 MB
        var res = new List<Case>();

        res.Add(await MmapCase(Mode.Copy, 7721, Count));
        res.Add(await MmapCase(Mode.Mmap, 7722, Count));
        res.Add(await MmapCase(Mode.MmapPre, 7723, Count));

        return res;
    }

    enum Mode { Copy, Mmap, MmapPre }

    static async Task<Case> MmapCase(Mode mode, int port, int count)
    {
        var path = Path.Combine(Common.DataDir, $"mmap_{port}.bin");
        var l = new TcpListener(IPAddress.Loopback, port);
        l.Start();
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5));
            var server = Task.Run(() => MmapLoop(mode, path, count, l, cts.Token));

            await Task.Delay(120);

            using var cli = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
            var s = cli.GetStream();
            await SendFrames(s, count, Frame, cts.Token);
            cli.Client.Shutdown(SocketShutdown.Send);

            return await server;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[mmap] {mode} 失败: {e.GetType().Name}: {e.Message}");
            return Case.Error("mmap", Label(mode));
        }
        finally
        {
            l.Stop();
            Common.TryDelete(path);
        }
    }

    static string Label(Mode m) => m switch
    {
        Mode.Copy => "V1 临时缓冲 + write()",
        Mode.Mmap => "V2 mmap 直读（首次触碰）",
        _ => "V3 mmap 直读（预触碰）",
    };

    static async Task<Case> MmapLoop(Mode mode, string path, int count, TcpListener l, CancellationToken ct)
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var sock = cli.Client;

        long total = (long)Frame * count;
        var lat = new double[count];
        var proc = Process.GetCurrentProcess();
        Stopwatch sw;
        TimeSpan c0, c1;

        if (mode == Mode.Copy)
        {
            var buf = ArrayPool<byte>.Shared.Rent(Frame);
            try
            {
                var span = buf.AsSpan(0, Frame);
                using var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None,
                                                   FileOptions.None, preallocationSize: total);
                sw = Stopwatch.StartNew();
                c0 = proc.TotalProcessorTime;
                for (int i = 0; i < count; i++)
                {
                    long t0 = Stopwatch.GetTimestamp();
                    ReceiveExactly(sock, span);
                    RandomAccess.Write(handle, span, (long)i * Frame);
                    lat[i] = Common.Ns(t0);
                }
                sw.Stop();
                c1 = proc.TotalProcessorTime;
            }
            finally { ArrayPool<byte>.Shared.Return(buf); }
        }
        else
        {
            using var mmf = MemoryMappedFile.CreateFromFile(path, FileMode.Create, null, total, MemoryMappedFileAccess.ReadWrite);
            using var view = mmf.CreateViewAccessor(0, total, MemoryMappedFileAccess.ReadWrite);

            unsafe
            {
                byte* p = null;
                view.SafeMemoryMappedViewHandle.AcquirePointer(ref p);
                try
                {
                    p += view.PointerOffset;
                    if (mode == Mode.MmapPre)
                        for (long o = 0; o < total; o += 4096) p[o] = 0;

                    sw = Stopwatch.StartNew();
                    c0 = proc.TotalProcessorTime;
                    for (int i = 0; i < count; i++)
                    {
                        var dst = new Span<byte>(p + (nint)((long)i * Frame), Frame);
                        long t0 = Stopwatch.GetTimestamp();
                        ReceiveExactly(sock, dst);
                        lat[i] = Common.Ns(t0);
                    }
                    sw.Stop();
                    c1 = proc.TotalProcessorTime;
                }
                finally { view.SafeMemoryMappedViewHandle.ReleasePointer(); }
            }
            view.Flush();
        }

        double mbps = total / 1048576.0 / sw.Elapsed.TotalSeconds;
        double cpuMs = (c1 - c0).TotalMilliseconds / count;

        return Case.From("mmap", Label(mode), lat, 0, 0,
            ("MBps", mbps), ("cpu_ms_per_frame", cpuMs), ("ok", Verify(path, count) ? 1 : 0));
    }

    static void ReceiveExactly(Socket sock, Span<byte> dst)
    {
        int off = 0;
        while (off < dst.Length)
        {
            int n = sock.Receive(dst[off..]);
            if (n <= 0) throw new EndOfStreamException();
            off += n;
        }
    }

    static bool Verify(string path, int count)
    {
        try
        {
            using var fs = File.OpenRead(path);
            Memory<byte> b = new byte[4];
            for (int i = 0; i < count; i += 25)
            {
                fs.Position = (long)i * Frame;
                if (fs.ReadByte() != Pattern) return false;
                fs.Position = (long)i * Frame + Frame - 4;
                fs.ReadExactly(b.Span);
                if (BinaryPrimitives.ReadInt32LittleEndian(b.Span) != i) return false;
            }
            return true;
        }
        catch { return false; }
    }

    // ==================== 客户端 ====================

    const byte Pattern = 0xA5;

    static async Task SendFrames(NetworkStream s, int count, int frameBytes, CancellationToken ct)
    {
        Memory<byte> buf = new byte[frameBytes];
        buf.Span.Fill(Pattern);
        for (int i = 0; i < count; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(buf.Span.Slice(frameBytes - 4), i);
            await s.WriteAsync(buf[..frameBytes], ct);
        }
    }
}

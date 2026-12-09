using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.MemoryMappedFiles;
using System.Net;
using System.Net.Sockets;

const int FrameBytes = 512 * 1024;      // 一批 512 KB
const int Count = 600;                  // 600 批 = 300 MB
const long Total = (long)FrameBytes * Count;
const byte Pattern = 0xA5;

var dir = Path.Combine(AppContext.BaseDirectory, "data");
Directory.CreateDirectory(dir);

Console.WriteLine($".NET {Environment.Version}｜loopback｜{Count} 批 × {FrameBytes / 1024} KB = {Total / 1048576} MB");
Console.WriteLine("准备动作（建文件/建映射/预触碰）全部在计时之外；收端用同一个同步 Socket.Receive");
Console.WriteLine("CPU 含客户端，三档相同，故差值可归因于服务端");
Console.WriteLine();
Console.WriteLine($"{"方案",-28}{"p50 ms",9}{"p99 ms",9}{"MB/s",9}{"CPU ms/帧",11}{"校验",7}");
Console.WriteLine(new string('-', 76));

await Case("V1 临时缓冲 + write()", Mode.Copy, 7611);
await Case("V2 mmap 直读（首次触碰）", Mode.Mmap, 7612);
await Case("V3 mmap 直读（预触碰）", Mode.MmapPre, 7613);

// ---------------- 驱动 ----------------

async Task Case(string label, Mode mode, int port)
{
    using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
    var server = Task.Run(() => Serve(mode, port, cts.Token));

    await Task.Delay(150);

    using var cli = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
    var s = cli.GetStream();
    await Send(s, Count, FrameBytes, cts.Token);
    cli.Client.Shutdown(SocketShutdown.Send);

    var r = await server;
    Console.WriteLine($"{label,-28}{r.P50,9:F3}{r.P99,9:F3}{r.MBps,9:N0}{r.CpuMsPerFrame,11:F3}{(r.Ok ? "OK" : "FAIL"),7}");
}

// ---------------- 服务端 ----------------

async Task<Res> Serve(Mode mode, int port, CancellationToken ct)
{
    var path = Path.Combine(dir, $"log_{port}.bin");
    var l = new TcpListener(IPAddress.Loopback, port);
    l.Start();
    try
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var sock = cli.Client;

        return await Task.Run(() => Loop(sock, mode, path), CancellationToken.None);
    }
    finally
    {
        l.Stop();
        try { File.Delete(path); } catch { }
    }
}

Res Loop(Socket sock, Mode mode, string path)
{
    var lat = new double[Count];
    var proc = Process.GetCurrentProcess();
    Stopwatch sw;
    TimeSpan c0, c1;

    if (mode == Mode.Copy)
    {
        var buf = ArrayPool<byte>.Shared.Rent(FrameBytes);
        try
        {
            var span = buf.AsSpan(0, FrameBytes);
            using var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None,
                                               FileOptions.None, preallocationSize: Total);

            sw = Stopwatch.StartNew();
            c0 = proc.TotalProcessorTime;
            for (int i = 0; i < Count; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                ReceiveExactly(sock, span);                                  // 拷贝 1：内核 → 用户缓冲
                RandomAccess.Write(handle, span, (long)i * FrameBytes);       // 拷贝 2：用户缓冲 → 页缓存（单次 write）
                lat[i] = Ms(t0);
            }
            sw.Stop();
            c1 = proc.TotalProcessorTime;
        }
        finally { ArrayPool<byte>.Shared.Return(buf); }
    }
    else
    {
        using var mmf = MemoryMappedFile.CreateFromFile(path, FileMode.Create, null, Total, MemoryMappedFileAccess.ReadWrite);
        using var view = mmf.CreateViewAccessor(0, Total, MemoryMappedFileAccess.ReadWrite);

        unsafe
        {
            byte* p = null;
            view.SafeMemoryMappedViewHandle.AcquirePointer(ref p);
            try
            {
                p += view.PointerOffset;

                if (mode == Mode.MmapPre)                       // 预触碰：先单独把缺页税交掉
                    for (long o = 0; o < Total; o += 4096) p[o] = 0;

                sw = Stopwatch.StartNew();
                c0 = proc.TotalProcessorTime;
                for (int i = 0; i < Count; i++)
                {
                    var dst = new Span<byte>(p + (nint)((long)i * FrameBytes), FrameBytes);
                    long t0 = Stopwatch.GetTimestamp();
                    ReceiveExactly(sock, dst);                  // 只有一次拷贝：内核 → 页缓存
                    lat[i] = Ms(t0);
                }
                sw.Stop();
                c1 = proc.TotalProcessorTime;
            }
            finally { view.SafeMemoryMappedViewHandle.ReleasePointer(); }
        }

        view.Flush();                                          // 计时之外
    }

    return new Res(Pct(lat, 0.50), Pct(lat, 0.99),
                   Total / 1048576.0 / sw.Elapsed.TotalSeconds,
                   (c1 - c0).TotalMilliseconds / Count,
                   Verify(path, Count, FrameBytes));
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

// ---------------- 客户端 ----------------

static async Task Send(NetworkStream s, int count, int frameBytes, CancellationToken ct)
{
    Memory<byte> buf = new byte[frameBytes];
    buf.Span.Fill(Pattern);
    for (int i = 0; i < count; i++)
    {
        BinaryPrimitives.WriteInt32LittleEndian(buf.Span.Slice(frameBytes - 4), i);
        await s.WriteAsync(buf[..frameBytes], ct);
    }
}

static bool Verify(string path, int count, int frameBytes)
{
    try
    {
        using var fs = File.OpenRead(path);
        Memory<byte> b = new byte[4];
        for (int i = 0; i < count; i += 50)
        {
            fs.Position = (long)i * frameBytes;
            if (fs.ReadByte() != Pattern) return false;
            fs.Position = (long)i * frameBytes + frameBytes - 4;
            fs.ReadExactly(b.Span);
            if (BinaryPrimitives.ReadInt32LittleEndian(b.Span) != i) return false;
        }
        return true;
    }
    catch { return false; }
}

static double Ms(long t0) => (Stopwatch.GetTimestamp() - t0) * 1000.0 / Stopwatch.Frequency;

static double Pct(double[] v, double q)
{
    var c = (double[])v.Clone();
    Array.Sort(c);
    return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
}

enum Mode { Copy, Mmap, MmapPre }

record Res(double P50, double P99, double MBps, double CpuMsPerFrame, bool Ok);

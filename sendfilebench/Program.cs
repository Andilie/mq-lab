// 读路径零拷贝验证：Read+Send vs sendfile(2) / TransmitFile
// 参考 Kestrel: Interop.Sys.SendFile(Linux) 与 Interop.Kernel32.TransmitFile(Windows)
using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

const int Frame = 512 * 1024;
const int Iters = 400;
const long Total = (long)Frame * Iters;

string dir = args.Length > 0 ? args[0] : "sfb-data";
Directory.CreateDirectory(dir);
string path = Path.Combine(dir, "seg.bin");

if (!File.Exists(path) || new FileInfo(path).Length != Total)
{
    using var h = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None,
                                  FileOptions.None, preallocationSize: Total);
    var b = ArrayPool<byte>.Shared.Rent(Frame);
    Random.Shared.NextBytes(b.AsSpan(0, Frame));
    for (int i = 0; i < Iters; i++)
        RandomAccess.Write(h, b.AsSpan(0, Frame), (long)i * Frame);
    ArrayPool<byte>.Shared.Return(b);
}

Console.WriteLine($"env  : {RuntimeInformation.OSDescription} / {Environment.ProcessorCount} cores / .NET {Environment.Version}");
Console.WriteLine($"file : {path}  {Total / 1048576.0:F0} MB   frame {Frame / 1024} KB x {Iters}");
Console.WriteLine();
Console.WriteLine($"{"variant",-30}{"p50 us",11}{"p99 us",11}{"MB/s",9}{"note",10}");
Console.WriteLine(new string('-', 72));

var hdr = new List<(string name, double p50, double p99, double mbps, string note)>();

// ---------- V0 读进缓冲再 Send ----------
var buf0 = GC.AllocateArray<byte>(Frame, pinned: true);
await Run("V0 Read + Send", (s, fh, i) =>
{
    RandomAccess.Read(fh, buf0.AsSpan(0, Frame), (long)i * Frame);
    s.Send(buf0, 0, Frame, SocketFlags.None);
});

// ---------- V1..Vn sendfile / TransmitFile ----------
if (OperatingSystem.IsWindows())
{
    // bytesPerSend 扫描：0 = 系统默认（约 64KB）
    foreach (int kb in new[] { 0, 64, 128, 256, 512 })
    {
        int per = kb * 1024;
        string label = kb == 0 ? "default(64K)" : $"{kb}K";
        await Run($"V Tx ps={label}", (s, fh, i) => Tx(s, fh, i, (uint)per));
    }
}
else
{
    await Run("V1 sendfile(2)", (s, fh, i) =>
    {
        int outFd = (int)s.SafeHandle.DangerousGetHandle();
        int inFd = (int)fh.DangerousGetHandle();
        long off = (long)i * Frame;
        long left = Frame;
        while (left > 0)
        {
            nint n = Native.sendfile(outFd, inFd, ref off, (nint)left);
            if (n < 0)
            {
                int errno = Marshal.GetLastWin32Error();
                if (errno == 4) continue;                         // EINTR
                if (errno == 11) { Thread.Sleep(0); continue; }    // EAGAIN
                throw new IOException($"sendfile failed: errno={errno}");
            }
            if (n == 0) throw new IOException("sendfile returned 0");
            left -= (long)n;
        }
    });
}

void Tx(Socket s, SafeFileHandle fh, int i, uint perSend)
{
    // TransmitFile 从"当前文件指针"开始发送，必须先定位
    if (!Native.SetFilePointerEx(fh.DangerousGetHandle(), (long)i * Frame, out _, Native.FILE_BEGIN))
        throw new IOException($"SetFilePointerEx failed: {Marshal.GetLastWin32Error()}");

    if (!Native.TransmitFileWindows(s.SafeHandle.DangerousGetHandle(), fh.DangerousGetHandle(),
                                    (uint)Frame, perSend, 0, 0, 0))
    {
        int err = Marshal.GetLastWin32Error();
        throw new IOException($"TransmitFile failed: err={err}");
    }
}

// ---------- 输出 ----------
Console.WriteLine(new string('-', 72));
foreach (var r in hdr)
    Console.WriteLine($"{r.name,-30}{r.p50,11:F1}{r.p99,11:F1}{r.mbps,9:F0}   {r.note}");

if (hdr.Count >= 2)
{
    var v0 = hdr[0];
    Console.WriteLine();
    for (int k = 1; k < hdr.Count; k++)
    {
        var v = hdr[k];
        Console.WriteLine($"{v.name,-30} vs V0: p50 {(v0.p50 - v.p50) / v0.p50 * 100,7:F1}%   p99 {(v0.p99 - v.p99) / v0.p99 * 100,7:F1}%   MB/s {(v.mbps - v0.mbps) / v0.mbps * 100,7:F1}%");
    }
    Console.WriteLine("(正数 = 比 V0 快)");
}

return;

async Task Run(string name, Action<Socket, SafeFileHandle, int> send)
{
    using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    listener.Listen(1);

    using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
    { ReceiveBufferSize = 4 << 20, NoDelay = true };

    var accept = listener.AcceptAsync();
    await client.ConnectAsync((IPEndPoint)listener.LocalEndPoint!);
    using var server = await accept;
    server.SendBufferSize = 4 << 20;
    server.NoDelay = true;

    var consumer = Task.Run(() =>
    {
        Memory<byte> b = new byte[1 << 20];
        long got = 0;
        while (got < Total)
        {
            int n = client.Receive(b.Span, SocketFlags.None);
            if (n <= 0) break;
            got += n;
        }
        return got;
    });

    using var fh = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.None);

    var lat = new double[Iters];
    var sw = Stopwatch.StartNew();
    try
    {
        for (int i = 0; i < Iters; i++)
        {
            long t0 = Stopwatch.GetTimestamp();
            send(server, fh, i);
            lat[i] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency;
        }
    }
    finally
    {
        sw.Stop();
    }

    long received = await consumer;
    Array.Sort(lat);
    int n2 = lat.Length;
    double p50 = lat[(int)(n2 * 0.50)] / 1000.0;                      // ns -> us
    double p99 = lat[Math.Min(n2 - 1, (int)(n2 * 0.99))] / 1000.0;
    double mbps = Total / 1048576.0 / sw.Elapsed.TotalSeconds;
    string flag = received == Total ? "ok" : $"SHORT:{received}";

    hdr.Add((name, p50, p99, mbps, flag));
}

static class Native
{
    public const uint FILE_BEGIN = 0;

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    public static extern bool SetFilePointerEx(nint hFile, long liDistanceToMove, out long newFilePointer, uint moveMethod);

    [DllImport("mswsock.dll", SetLastError = true, EntryPoint = "TransmitFile")]
    [return: MarshalAs(UnmanagedType.Bool)]
    public static extern bool TransmitFileWindows(nint hSocket, nint hFile,
        uint bytesToWrite, uint bytesPerSend, nint overlapped, nint transmitBuffers, uint flags);

    [DllImport("libc", SetLastError = true)]
    public static extern nint sendfile(int outFd, int inFd, ref long offset, nint count);
}

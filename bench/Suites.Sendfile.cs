using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Microsoft.Win32.SafeHandles;

static partial class Suites
{
    // ==================== 7) 读路径零拷贝 ====================

    const int SfFrame = 512 * 1024;
    const int SfFrames = 400;

    public static async Task<List<Case>> Sendfile()
    {
        var res = new List<Case>();
        string path = Path.Combine(Common.DataDir, "sf-seg.bin");
        long total = (long)SfFrames * SfFrame;

        if (!File.Exists(path) || new FileInfo(path).Length != total)
        {
            using var h = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None,
                                          FileOptions.None, preallocationSize: total);
            Memory<byte> seed = new byte[SfFrame];
            Random.Shared.NextBytes(seed.Span);
            for (int i = 0; i < SfFrames; i++)
                RandomAccess.Write(h, seed.Span, (long)i * SfFrame);
        }

        var buf = GC.AllocateArray<byte>(SfFrame, pinned: true);

        // V0：读进托管缓冲再 Send（当前实现）
        res.Add(await SfRun(path, "V0 Read + Send", (s, fh, i) =>
        {
            RandomAccess.Read(fh, buf.AsSpan(0, SfFrame), (long)i * SfFrame);
            s.Send(buf, 0, SfFrame, SocketFlags.None);
            return 0L;
        }));

        if (OperatingSystem.IsWindows())
        {
            // bytesPerSend 扫描：0 是 Kestrel 的写法（系统默认 ≈64K）
            foreach (int kb in new[] { 0, 256 })
            {
                int per = kb * 1024;
                string label = $"Tx ps={(kb == 0 ? "default" : kb + "K")}";
                res.Add(await SfRun(path, label, (s, fh, i) => TxWin(s, fh, i, per)));
            }

            // BCL 的异步零拷贝：Winsock TransmitPackets，完成走 IOCP
            res.Add(await SfSendPackets(path, 256 * 1024));
        }
        else
        {
            res.Add(await SfRun(path, "sendfile(2)", SendfileLinux));
        }

        // TLS：零拷贝不可用，必须走"读 → 加密 → 发"
        res.Add(await SfTls(path));

        return res;
    }

    /// <summary>TLS 连接上的读路径。sendfile/TransmitFile 在此不可用——数据必须先到用户态加密。</summary>
    static async Task<Case> SfTls(string path)
    {
        long total = (long)SfFrames * SfFrame;

        using var cert = SfSelfSigned();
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

        using var clientSsl = new System.Net.Security.SslStream(
            new NetworkStream(client, ownsSocket: false), false, (_, _, _, _) => true);

        var consumer = Task.Run(async () =>
        {
            await clientSsl.AuthenticateAsClientAsync("localhost");
            Memory<byte> b = new byte[1 << 16];
            long got = 0;
            while (got < total)
            {
                int n = await clientSsl.ReadAsync(b);
                if (n <= 0) break;
                got += n;
            }
            return got;
        });

        using var serverSsl = new System.Net.Security.SslStream(new NetworkStream(server, ownsSocket: false));
        await serverSsl.AuthenticateAsServerAsync(cert, false, System.Security.Authentication.SslProtocols.None, false);

        var buf = GC.AllocateArray<byte>(SfFrame, pinned: true);
        using var fh = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.None);

        var lat = new double[SfFrames];
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 0; i < SfFrames; i++)
        {
            long t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            RandomAccess.Read(fh, buf.AsSpan(0, SfFrame), (long)i * SfFrame);
            serverSsl.Write(buf, 0, SfFrame);          // 用户态加密，无法零拷贝
            lat[i] = Common.Ns(t0);
        }
        sw.Stop();

        long received = await consumer;
        double mbps = total / 1048576.0 / sw.Elapsed.TotalSeconds;

        var c = Case.From("sendfile", "SSL Read + SslStream.Write", lat, 0, 0, ("MBps", mbps));
        if (received != total) c.Metrics["short_bytes"] = received;
        return c;
    }

    static System.Security.Cryptography.X509Certificates.X509Certificate2 SfSelfSigned()
    {
        using var rsa = System.Security.Cryptography.RSA.Create(2048);
        var req = new System.Security.Cryptography.X509Certificates.CertificateRequest(
            "CN=localhost",
            rsa,
            System.Security.Cryptography.HashAlgorithmName.SHA256,
            System.Security.Cryptography.RSASignaturePadding.Pkcs1);
        var tmp = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        // PFX 往返一次，确保私钥可用
        return System.Security.Cryptography.X509Certificates.X509CertificateLoader.LoadPkcs12(
            tmp.Export(System.Security.Cryptography.X509Certificates.X509ContentType.Pfx), null);
    }

    static async Task<Case> SfRun(string path, string label, Func<Socket, SafeFileHandle, int, long> send)
    {
        long total = (long)SfFrames * SfFrame;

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
            while (got < total)
            {
                int n = client.Receive(b.Span, SocketFlags.None);
                if (n <= 0) break;
                got += n;
            }
            return got;
        });

        using var fh = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.None);

        var lat = new double[SfFrames];
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 0; i < SfFrames; i++)
        {
            long t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            send(server, fh, i);
            lat[i] = Common.Ns(t0);
        }
        sw.Stop();

        long received = await consumer;
        double mbps = total / 1048576.0 / sw.Elapsed.TotalSeconds;

        var c = Case.From("sendfile", label, lat, 0, 0, ("MBps", mbps));
        if (received != total) c.Metrics["short_bytes"] = received;
        return c;
    }

    /// <summary>
    /// Windows 的 BCL 异步零拷贝：Socket.SendPacketsAsync + SendPacketsElement(文件, offset, count)。
    /// 底层是 Winsock 的 TransmitPackets，完成通知走 IOCP，不需要 P/Invoke。
    /// 注意 SendPacketsSendSize 对应 bytesPerSend，默认 0(≈64KB)，必须显式设大。
    /// </summary>
    [SupportedOSPlatform("windows")]
    static async Task<Case> SfSendPackets(string path, int perSend)
    {
        long total = (long)SfFrames * SfFrame;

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
            while (got < total)
            {
                int n = client.Receive(b.Span, SocketFlags.None);
                if (n <= 0) break;
                got += n;
            }
            return got;
        });

        // SendPacketsElement(FileStream) 在 Windows 上要求 async FileStream
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.Asynchronous);

        using var saea = new SocketAsyncEventArgs
        {
            SendPacketsSendSize = perSend,
            SendPacketsFlags = TransmitFileOptions.UseKernelApc,
        };

        TaskCompletionSource<bool>? wait = null;
        saea.Completed += (_, e) => wait?.TrySetResult(e.SocketError == SocketError.Success);

        var lat = new double[SfFrames];
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 0; i < SfFrames; i++)
        {
            var cur = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            wait = cur;
            saea.SendPacketsElements = [new SendPacketsElement(fs, (long)i * SfFrame, SfFrame)];

            long t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            if (!server.SendPacketsAsync(saea))
            {
                if (saea.SocketError != SocketError.Success)
                    throw new IOException($"SendPackets sync error: {saea.SocketError}");
                lat[i] = Common.Ns(t0);
                continue;
            }
            await cur.Task;
            lat[i] = Common.Ns(t0);
        }
        sw.Stop();

        long received = await consumer;
        double mbps = total / 1048576.0 / sw.Elapsed.TotalSeconds;

        var c = Case.From("sendfile", "Tx Async (SendPackets)", lat, 0, 0, ("MBps", mbps));
        if (received != total) c.Metrics["short_bytes"] = received;
        return c;
    }

    // ---------- Windows ----------

    const uint SF_FILE_BEGIN = 0;

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    static extern bool SetFilePointerEx(nint hFile, long distance, out long newPos, uint method);

    [DllImport("mswsock.dll", SetLastError = true, EntryPoint = "TransmitFile")]
    [return: MarshalAs(UnmanagedType.Bool)]
    static extern bool TxTransmitFile(nint hSocket, nint hFile,
        uint bytesToWrite, uint bytesPerSend, nint overlapped, nint transmitBuffers, uint flags);

    static long TxWin(Socket s, SafeFileHandle fh, int i, int bytesPerSend)
    {
        if (!SetFilePointerEx(fh.DangerousGetHandle(), (long)i * SfFrame, out _, SF_FILE_BEGIN))
            throw new IOException($"SetFilePointerEx: {Marshal.GetLastWin32Error()}");

        if (!TxTransmitFile(s.SafeHandle.DangerousGetHandle(), fh.DangerousGetHandle(),
                            (uint)SfFrame, (uint)bytesPerSend, 0, 0, 0))
            throw new IOException($"TransmitFile: {Marshal.GetLastWin32Error()}");

        return 0;
    }

    // ---------- Linux ----------

    [DllImport("libc", SetLastError = true)]
    static extern nint sendfile(int outFd, int inFd, ref long offset, nint count);

    static long SendfileLinux(Socket s, SafeFileHandle fh, int i)
    {
        int outFd = (int)s.SafeHandle.DangerousGetHandle();
        int inFd = (int)fh.DangerousGetHandle();
        long off = (long)i * SfFrame;
        long left = SfFrame;

        while (left > 0)
        {
            nint n = sendfile(outFd, inFd, ref off, (nint)left);
            if (n < 0)
            {
                int errno = Marshal.GetLastWin32Error();
                if (errno == 4) continue;                        // EINTR
                if (errno == 11) { Thread.Sleep(0); continue; }   // EAGAIN
                throw new IOException($"sendfile: errno={errno}");
            }
            if (n == 0) throw new IOException("sendfile returned 0");
            left -= (long)n;
        }
        return 0;
    }
}

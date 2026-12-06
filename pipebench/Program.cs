using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

const int BigFrame = 512 * 1024;
const int BigCount = 1000;
const int SmallFrame = 1024;
const int SmallCount = 100_000;

Console.WriteLine($".NET {Environment.Version}｜loopback｜收端只做分帧与计数，不落盘（两个方案下游工作完全相同）");
Console.WriteLine($"{"负载",-20}{"方案",-14}{"帧/秒",12}{"MB/s",10}{"耗时",9}");
Console.WriteLine(new string('-', 65));

await Case("大批 512KB×1000", BigFrame, BigCount, plain: true, port: 7511);
await Case("大批 512KB×1000", BigFrame, BigCount, plain: false, port: 7512);
await Case("小帧 1KB×100000", SmallFrame, SmallCount, plain: true, port: 7521);
await Case("小帧 1KB×100000", SmallFrame, SmallCount, plain: false, port: 7522);

// ---------------- 用例驱动 ----------------

async Task Case(string label, int frameBytes, int count, bool plain, int port)
{
    using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
    var server = Task.Run(() => plain
        ? ServePlain(port, count, frameBytes, cts.Token)
        : ServePipe(port, count, frameBytes, cts.Token));

    await Task.Delay(120);

    using var cli = new TcpClient("127.0.0.1", port) { NoDelay = true, SendBufferSize = 1 << 20 };
    var s = cli.GetStream();

    var sw = Stopwatch.StartNew();
    await Send(s, frameBytes, count, cts.Token);
    cli.Client.Shutdown(SocketShutdown.Send);   // 发完就半关，否则 Pipe 那边的 pump 会一直等 EOF
    long got = await server;
    sw.Stop();

    double sec = sw.Elapsed.TotalSeconds;
    double mb = got / 1048576.0;
    Console.WriteLine($"{label,-20}{(plain ? "ReadExactly" : "Pipe"),-14}{count / sec,12:N0}{mb / sec,10:N0}{sec,8:F2} s");
}

// ---------------- 现状：两次 ReadExactly + 复用缓冲 ----------------

async Task<long> ServePlain(int port, int count, int frameBytes, CancellationToken ct)
{
    var l = new TcpListener(IPAddress.Loopback, port);
    l.Start();
    try
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var s = cli.GetStream();

        var rented = ArrayPool<byte>.Shared.Rent(frameBytes);
        Memory<byte> buf = rented;
        Memory<byte> head = new byte[4];
        try
        {
            long got = 0;
            for (int i = 0; i < count; i++)
            {
                await s.ReadExactlyAsync(head[..4], ct);              // 第一次读：长度前缀
                int len = BinaryPrimitives.ReadInt32LittleEndian(head.Span);
                await s.ReadExactlyAsync(buf[..len], ct);             // 第二次读：正文
                got += len;
            }
            return got;
        }
        finally { ArrayPool<byte>.Shared.Return(rented); }
    }
    finally { l.Stop(); }
}

// ---------------- 新版：Pipe + 固定段池 + SequenceReader 分帧 ----------------

async Task<long> ServePipe(int port, int count, int frameBytes, CancellationToken ct)
{
    var l = new TcpListener(IPAddress.Loopback, port);
    l.Start();
    try
    {
        using var cli = await l.AcceptTcpClientAsync(ct);
        cli.NoDelay = true;
        cli.ReceiveBufferSize = 1 << 20;
        var s = cli.GetStream();

        // 段大小跟着帧大小走：大帧用大段，避免一帧被切成 8 段、读者被唤醒 8 次
        int seg = Math.Clamp(frameBytes, 64 * 1024, 512 * 1024);
        var pool = new FixedSegmentPool(seg, 512);
        var pipe = new Pipe(new PipeOptions(
            pool,
            pauseWriterThreshold: (long)seg * 32,
            resumeWriterThreshold: (long)seg * 16,
            minimumSegmentSize: seg,
            useSynchronizationContext: false));

        var pump = PumpAsync(s, pipe.Writer, seg, ct);

        long got = 0;
        int seen = 0;
        var reader = pipe.Reader;
        try
        {
            while (seen < count)
            {
                var res = await reader.ReadAsync(ct);
                var seq = res.Buffer;
                var sr = new SequenceReader<byte>(seq);

                while (seen < count)
                {
                    if (!sr.TryReadLittleEndian(out int len)) break;        // 不足 4 字节
                    if (sr.Remaining < len) { sr.Rewind(4); break; }       // 整帧未到齐
                    sr.Advance(len);                                       // 只消费正文，不搬运
                    got += len;
                    seen++;
                }

                reader.AdvanceTo(sr.Position, seq.End);   // 残帧留在缓冲里，不消费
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
    finally { l.Stop(); }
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

// ---------------- 发送端：打包成块写，避免客户端成为瓶颈 ----------------

static async Task Send(NetworkStream s, int frameBytes, int count, CancellationToken ct)
{
    int perBlock = Math.Max(1, Math.Min(64, (512 * 1024) / (frameBytes + 4)));
    int blockBytes = perBlock * (frameBytes + 4);
    Memory<byte> block = new byte[blockBytes];
    Random.Shared.NextBytes(block.Span);
    for (int i = 0; i < perBlock; i++)                       // 先填随机数，再写长度前缀
        BinaryPrimitives.WriteInt32LittleEndian(block.Span.Slice(i * (frameBytes + 4)), frameBytes);

    int done = 0;
    while (done < count)
    {
        int n = Math.Min(perBlock, count - done);
        await s.WriteAsync(block.Slice(0, n * (frameBytes + 4)), ct);
        done += n;
    }
}

// ---------------- 固定段池：Pipe 的 MemoryPool<byte> 实现 ----------------

sealed class FixedSegmentPool : MemoryPool<byte>
{
    private readonly ConcurrentQueue<Seg> _free = new();
    private readonly int _segSize;
    private readonly int _max;
    private int _live;

    public FixedSegmentPool(int segSize, int maxSegments)
    {
        _segSize = segSize;
        _max = maxSegments;
    }

    public override int MaxBufferSize => _segSize;

    public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
    {
        if (minBufferSize > _segSize)
            throw new ArgumentOutOfRangeException(nameof(minBufferSize), $"段大小 {_segSize} 装不下 {minBufferSize}");

        if (_free.TryDequeue(out var seg)) return seg;

        if (Interlocked.Increment(ref _live) > _max)
        {
            Interlocked.Decrement(ref _live);
            throw new InvalidOperationException($"段池耗尽（上限 {_max}）");
        }
        return new Seg(this, new byte[_segSize]);
    }

    protected override void Dispose(bool disposing) { }

    internal void Give(Seg s) => _free.Enqueue(s);

    internal sealed class Seg : IMemoryOwner<byte>
    {
        private readonly FixedSegmentPool _owner;
        public Seg(FixedSegmentPool owner, byte[] array) { _owner = owner; Array = array; }
        public byte[] Array { get; }
        public Memory<byte> Memory => Array;
        public void Dispose() => _owner.Give(this);
    }
}

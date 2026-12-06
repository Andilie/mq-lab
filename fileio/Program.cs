using System.Buffers;
using System.Diagnostics;
using System.Reflection;

const int Sz = 512 * 1024;
const int N = 400;

var dir = args.Length > 0 ? args[0] : Path.Combine(AppContext.BaseDirectory, "data");
Directory.CreateDirectory(dir);

Console.WriteLine($".NET {Environment.Version} / {Environment.ProcessorCount} 核 / 512 KB × {N} / {dir}");

Console.WriteLine();
Console.WriteLine("=== RandomAccess 的 3 参数重载（完整签名）===");
foreach (var m in typeof(RandomAccess).GetMethods(BindingFlags.Public | BindingFlags.Static)
                                    .Where(m => m.GetParameters().Length == 3))
    Console.WriteLine("  " + m);

// ---- 构造 3 段与 8 段的源 ----
Memory<byte> head = new byte[8];
Memory<byte> partA = new byte[Sz / 2];
Memory<byte> partB = new byte[Sz - head.Length - partA.Length];
Random.Shared.NextBytes(partA.Span);
Random.Shared.NextBytes(partB.Span);

var s0 = new Seg(head);
var sLast = s0.Append(partA).Append(partB);
var seq = new ReadOnlySequence<byte>(s0, 0, sLast, sLast.Memory.Length);

ReadOnlyMemory<byte>[] three = [head, partA, partB];

const int Seg8 = Sz / 8;
var eightArr = new byte[8][];
var eight = new ReadOnlyMemory<byte>[8];
for (int i = 0; i < 8; i++) { eightArr[i] = new byte[Seg8]; Random.Shared.NextBytes(eightArr[i]); eight[i] = eightArr[i]; }

Console.WriteLine();
Console.WriteLine($"3 段：{three.Length} 个 buffer，合计 {three.Sum(x => x.Length):N0} 字节");
Console.WriteLine($"8 段：{eight.Length} 个 buffer，合计 {eight.Sum(x => x.Length):N0} 字节");
Console.WriteLine();

Memory<byte> dst = new byte[Sz];
long cap = (long)Sz * (N + 80) * 2;

var h = File.OpenHandle(Path.Combine(dir, "s.bin"), FileMode.Create, FileAccess.ReadWrite, FileShare.None,
                        FileOptions.None, preallocationSize: cap);

// 1) 只拼装，不写
var lat1 = Run(N, _ => seq.CopyTo(dst.Span));
Print("拼装：Sequence(3 段) → 连续缓冲（无 IO）", lat1);

// 2) 拼装 + 写
long off2 = 0;
var lat2 = Run(N, _ =>
{
    seq.CopyTo(dst.Span);
    RandomAccess.Write(h, dst.Span, off2);
    off2 += Sz;
});
Print("拼装 + RandomAccess.Write", lat2);

// 3) scatter 直写 3 段（写到文件后半段，避免与上面重叠）
long off3 = cap / 2;
var lat3 = Run(N, _ =>
{
    RandomAccess.Write(h, three, off3);
    off3 += Sz;
});
Print("scatter 直写（3 段，不拼装）", lat3);

// 4) scatter 直写 8 段
long off4 = cap / 2 + (long)Sz * N;
var lat4 = Run(N, _ =>
{
    RandomAccess.Write(h, eight, off4);
    off4 += Sz;
});
Print("scatter 直写（8 段，不拼装）", lat4);

// 5) 纯写连续缓冲（对照）
long off5 = 0;
var lat5 = Run(N, _ =>
{
    RandomAccess.Write(h, dst.Span, off5);
    off5 += Sz;
});
Print("纯 RandomAccess.Write（连续，对照）", lat5);

Console.WriteLine();
Console.WriteLine($"拼装成本      ≈ {P50(lat1),7:F1} µs");
Console.WriteLine($"scatter 3 段   ≈ {P50(lat3),7:F1} µs   相比「拼装+写」省 {P50(lat2) - P50(lat3),7:F1} µs");
Console.WriteLine($"scatter 8 段   ≈ {P50(lat4),7:F1} µs   比 3 段多 {P50(lat4) - P50(lat3),6:F1} µs");
Console.WriteLine($"纯写（连续）    ≈ {P50(lat5),7:F1} µs   scatter 3 段的额外开销 {P50(lat3) - P50(lat5),6:F1} µs");

// ---- 校验 scatter 写出的字节是否正确 ----
{
    Memory<byte> back = new byte[Sz];
    long first = (cap / 2) / Sz * Sz;
    RandomAccess.Read(h, back.Span, first);
    bool ok = back.Span[..8].SequenceEqual(head.Span)
           && back.Span.Slice(8, partA.Length).SequenceEqual(partA.Span)
           && back.Span.Slice(8 + partA.Length).SequenceEqual(partB.Span);
    Console.WriteLine($"校验 3 段 scatter 内容：{(ok ? "OK" : "MISMATCH")}");
}

h.Dispose();
foreach (var f in Directory.GetFiles(dir)) { try { File.Delete(f); } catch { } }

// ---------------- helpers ----------------

static double[] Run(int n, Action<long> act)
{
    for (int i = 0; i < 20; i++) act(i);
    var lat = new double[n];
    for (int i = 0; i < n; i++)
    {
        long t0 = Stopwatch.GetTimestamp();
        act(i);
        lat[i] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency;
    }
    Array.Sort(lat);
    return lat;
}

static double P50(double[] a) => a[a.Length / 2] / 1000.0;

static void Print(string name, double[] lat)
{
    Console.WriteLine($"{name,-44} p50 {lat[lat.Length / 2] / 1000,8:F1} µs   p99 {lat[(int)(lat.Length * 0.99)] / 1000,8:F1} µs");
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

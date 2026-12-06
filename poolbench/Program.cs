using System.Buffers;
using System.Diagnostics;
using System.Reflection;
using CtMemoryOwner = CommunityToolkit.HighPerformance.Buffers.MemoryOwner<byte>;
using CtSpanOwner = CommunityToolkit.HighPerformance.Buffers.SpanOwner<byte>;
using DnMemoryOwner = DotNext.Buffers.MemoryOwner<byte>;

if (args.Length > 0 && args[0] == "api")
{
    DumpApi();
    return;
}

const int Sz = 512 * 1024;       // 512 KB，正是我们一批的大小
const int NAlloc = 1000;         // 真分配的轮次（控制 GC 压力）
const int NPool = 5000;          // 池化的轮次

// 源数据：模拟已经从 socket 收到的 512 KB。Random.NextBytes 会触碰全部页。
var src = new byte[Sz];
Random.Shared.NextBytes(src);
var pre = new byte[Sz];          // 预分配目标，用来隔离"纯 Span 拷贝"的成本

Console.WriteLine($"512 KB 缓冲｜每个方案都通过 Span 完整搬运 512 KB｜.NET {Environment.Version}");
Console.WriteLine($"池化 {NPool} 轮 / 分配 {NAlloc} 轮");
Console.WriteLine($"512 KB 数组的代际 = {GC.GetGeneration(src)}（2 = LOH）");

{
    var a = ArrayPool<byte>.Shared.Rent(Sz);
    ArrayPool<byte>.Shared.Return(a);
    var b = ArrayPool<byte>.Shared.Rent(Sz);
    ArrayPool<byte>.Shared.Return(b);
    Console.WriteLine($"ArrayPool 复用同一数组 = {ReferenceEquals(a, b)}，实际长度 = {a.Length:N0}");
}

Console.WriteLine();
Console.WriteLine($"{"方案（都含 512KB Span 拷贝）",-40}{"ns/op",10}{"B/op",8}{"gen2",6}");
Console.WriteLine(new string('-', 66));

BenchPureCopy();
BenchArrayPoolCopy();
BenchArrayPoolCopyClear();
BenchMemoryPoolCopy();
BenchCtSpanOwnerCopy();
BenchCtMemoryOwnerCopy();
BenchDnMemoryOwnerCopy();
BenchNewArrayCopy();

Console.WriteLine();
BenchSpanFillVsLoop();

// ---------------- 各方案：都必须完整搬运 512 KB ----------------

void BenchPureCopy()
{
    for (int i = 0; i < 100; i++) src.AsSpan().CopyTo(pre);
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++) src.AsSpan().CopyTo(pre);
    sw.Stop();
    Report("纯 Span 拷贝（目标预分配，无租用）", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchArrayPoolCopy()
{
    for (int i = 0; i < 100; i++) { var a = ArrayPool<byte>.Shared.Rent(Sz); src.AsSpan().CopyTo(a); ArrayPool<byte>.Shared.Return(a); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        var a = ArrayPool<byte>.Shared.Rent(Sz);
        src.AsSpan().CopyTo(a.AsSpan(0, Sz));
        ArrayPool<byte>.Shared.Return(a);
    }
    sw.Stop();
    Report("ArrayPool + Span 拷贝", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchArrayPoolCopyClear()
{
    for (int i = 0; i < 100; i++) { var a = ArrayPool<byte>.Shared.Rent(Sz); a.AsSpan(0, Sz).Clear(); ArrayPool<byte>.Shared.Return(a); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        var a = ArrayPool<byte>.Shared.Rent(Sz);
        var s = a.AsSpan(0, Sz);
        s.Clear();                 // 这 512 KB 是实打实写一遍
        s[0] = 1;
        ArrayPool<byte>.Shared.Return(a);
    }
    sw.Stop();
    Report("ArrayPool + Span Clear（写满 512KB）", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchMemoryPoolCopy()
{
    for (int i = 0; i < 100; i++) { using var o = MemoryPool<byte>.Shared.Rent(Sz); src.AsSpan().CopyTo(o.Memory.Span); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        using var o = MemoryPool<byte>.Shared.Rent(Sz);
        src.AsSpan().CopyTo(o.Memory.Span);
    }
    sw.Stop();
    Report("MemoryPool.Shared + Span 拷贝", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchCtSpanOwnerCopy()
{
    for (int i = 0; i < 100; i++) { var o = CtSpanOwner.Allocate(Sz); src.AsSpan().CopyTo(o.Span); o.Dispose(); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        var o = CtSpanOwner.Allocate(Sz);
        src.AsSpan().CopyTo(o.Span);
        o.Dispose();
    }
    sw.Stop();
    Report("CT SpanOwner + Span 拷贝", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchCtMemoryOwnerCopy()
{
    for (int i = 0; i < 100; i++) { using var o = CtMemoryOwner.Allocate(Sz); src.AsSpan().CopyTo(o.Memory.Span); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        using var o = CtMemoryOwner.Allocate(Sz);
        src.AsSpan().CopyTo(o.Memory.Span);
    }
    sw.Stop();
    Report("CT MemoryOwner + Span 拷贝", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchDnMemoryOwnerCopy()
{
    for (int i = 0; i < 100; i++) { var o = new DnMemoryOwner(ArrayPool<byte>.Shared, Sz); src.AsSpan().CopyTo(o.Span); o.Dispose(); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NPool; i++)
    {
        var o = new DnMemoryOwner(ArrayPool<byte>.Shared, Sz);
        src.AsSpan().CopyTo(o.Span);
        o.Dispose();
    }
    sw.Stop();
    Report("DotNext MemoryOwner + Span 拷贝", NPool, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

void BenchNewArrayCopy()
{
    for (int i = 0; i < 50; i++) { var a = new byte[Sz]; src.AsSpan().CopyTo(a); }
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    int g2 = GC.CollectionCount(2);
    long b0 = GC.GetAllocatedBytesForCurrentThread();
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < NAlloc; i++)
    {
        var a = new byte[Sz];          // 构造即清零 512 KB
        src.AsSpan().CopyTo(a);
    }
    sw.Stop();
    Report("new byte[512KB] + Span 拷贝", NAlloc, sw, GC.GetAllocatedBytesForCurrentThread() - b0, GC.CollectionCount(2) - g2);
}

// Span 到底值钱在哪：批量填 vs 逐字节循环
static void BenchSpanFillVsLoop()
{
    const int N = 2000;
    var buf = new byte[Sz];

    for (int i = 0; i < 50; i++) buf.AsSpan().Fill(0x5A);
    var sw = Stopwatch.StartNew();
    for (int i = 0; i < N; i++) buf.AsSpan().Fill(0x5A);
    sw.Stop();
    double fillNs = sw.Elapsed.TotalMilliseconds * 1e6 / N;

    for (int i = 0; i < 50; i++) { var s = buf.AsSpan(); for (int j = 0; j < s.Length; j++) s[j] = 0x5A; }
    sw.Restart();
    for (int i = 0; i < N; i++) { var s = buf.AsSpan(); for (int j = 0; j < s.Length; j++) s[j] = 0x5A; }
    sw.Stop();
    double loopNs = sw.Elapsed.TotalMilliseconds * 1e6 / N;

    Console.WriteLine($"Span.Fill 512KB          {fillNs,9:N0} ns   {Sz / (fillNs / 1e9) / 1e9,6:F1} GB/s");
    Console.WriteLine($"逐字节循环（带边界检查）  {loopNs,9:N0} ns   {Sz / (loopNs / 1e9) / 1e9,6:F1} GB/s");
    Console.WriteLine($"Span.Fill 快 {loopNs / fillNs:F1} 倍");
}

static void Report(string name, int iters, Stopwatch sw, long bytes, int gen2)
{
    Console.WriteLine($"{name,-40}{sw.Elapsed.TotalMilliseconds * 1e6 / iters,10:N0}{bytes / (double)iters,8:N0}{gen2,6}");
}

// ---------------- API 反射导出 ----------------

static void DumpApi()
{
    ShowAsm(typeof(DnMemoryOwner).Assembly, "DotNext.Buffers",
        "SpanOwner`1", "MemoryOwner`1", "SpanReader`1", "SpanWriter`1",
        "BufferWriterSlim`1", "PoolingArrayBufferWriter`1", "Memory");

    ShowAsm(typeof(CtMemoryOwner).Assembly, "CommunityToolkit.HighPerformance.Buffers",
        "SpanOwner`1", "MemoryOwner`1");

    Console.WriteLine("=== 关键问题 ===");
    var asm = typeof(DnMemoryOwner).Assembly;
    var dnSpan = asm.GetType("DotNext.Buffers.SpanOwner`1");
    var dnRental = asm.GetType("DotNext.Buffers.MemoryRental`1");
    var dnSeq = asm.GetType("DotNext.Buffers.SequenceReader`1");
    Console.WriteLine($"DotNext.Buffers.SpanOwner`1       存在 = {dnSpan is not null}，ref struct = {dnSpan?.IsByRefLike}");
    Console.WriteLine($"DotNext.Buffers.MemoryRental`1    存在 = {dnRental is not null}");
    Console.WriteLine($"DotNext.Buffers.SequenceReader`1  存在 = {dnSeq is not null}");
    Console.WriteLine($"BCL System.Buffers.SequenceReader`1 存在 = {typeof(System.Buffers.SequenceReader<byte>).IsByRefLike}");
}

static void ShowAsm(Assembly asm, string ns, params string[] interesting)
{
    var ver = asm.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
              ?? asm.GetName().Version?.ToString() ?? "?";
    Console.WriteLine($"=== {asm.GetName().Name}  {ver} ===");
    Console.WriteLine($"程序集: {asm.Location}");

    Type[] types;
    try { types = asm.GetExportedTypes().Where(t => t.Namespace == ns).OrderBy(t => t.Name).ToArray(); }
    catch (Exception e) { Console.WriteLine($"[枚举失败] {e.GetType().Name}: {e.Message}"); Console.WriteLine(); return; }

    var visible = types.Where(t => !t.Name.StartsWith("<")).ToArray();
    Console.WriteLine($"命名空间 {ns} 公开类型 {visible.Length} 个（已过滤编译器生成的缓存类）：");
    foreach (var t in visible) Console.WriteLine($"  {Kind(t),-13}{t.Name}");
    Console.WriteLine();

    foreach (var n in interesting) DumpType(asm, ns + "." + n);
    Console.WriteLine();
}

static void DumpType(Assembly asm, string fullName)
{
    var t = asm.GetType(fullName);
    if (t is null) { Console.WriteLine($"  [未找到] {fullName}"); return; }

    Console.WriteLine($"--- {t.FullName}  ({Kind(t)}) ---");
    foreach (var c in t.GetConstructors())
    {
        var ps = c.GetParameters().Select(p => $"{p.ParameterType.Name} {p.Name}" + (p.HasDefaultValue ? " = …" : ""));
        Console.WriteLine($"  ctor({string.Join(", ", ps)})");
    }

    var props = t.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly);
    if (props.Length > 0) Console.WriteLine("  props:   " + string.Join(", ", props.Select(p => p.Name)));

    var ms = t.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly)
              .Where(m => !m.IsSpecialName).Select(m => m.Name).Distinct();
    if (ms.Any()) Console.WriteLine("  methods: " + string.Join(", ", ms));
    Console.WriteLine();
}

static string Kind(Type t) => t.IsInterface ? "interface"
    : t.IsValueType ? (t.IsByRefLike ? "ref struct" : "struct")
    : t.IsAbstract && t.IsSealed ? "static class" : "class";

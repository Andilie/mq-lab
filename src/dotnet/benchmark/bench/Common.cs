using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.InteropServices;

/// <summary>一条测量结果。指标名用字符串，方便不同量纲的套件共用同一份 JSON。</summary>
sealed class Case
{
    public string Suite { get; init; } = "";
    public string Name { get; init; } = "";
    public Dictionary<string, double> Metrics { get; init; } = new();

    public static Case From(string suite, string name, double[] latNs, double bytesPerOp = 0, int gen2 = 0,
                            params (string key, double val)[] extra)
    {
        Array.Sort(latNs);
        var m = new Dictionary<string, double>
        {
            ["p50_ns"] = latNs[(int)(0.50 * (latNs.Length - 1))],
            ["p99_ns"] = latNs[(int)(0.99 * (latNs.Length - 1))],
            ["B_per_op"] = bytesPerOp,
            ["gen2"] = gen2,
        };
        foreach (var (k, v) in extra) m[k] = v;
        return new Case { Suite = suite, Name = name, Metrics = m };
    }

    public static Case Error(string suite, string name) =>
        new() { Suite = suite, Name = name, Metrics = new() { ["error"] = 1 } };
}

record EnvInfo(string os, string arch, int cores, string dotnet, string timestamp);

// provenance 可为 null：读旧基线 JSON 时不存在该字段，不能因此让比对失败。
record Bundle(EnvInfo env, int rounds, List<Case> cases, Provenance? provenance = null);

static class Common
{
    /// <summary>
    /// 临时数据目录。默认在程序目录下，但**必须**能改——写系统盘会把磁盘相关数字放大 1.3–2 倍。
    /// 用 --data 指定，并始终打印出来。
    /// </summary>
    public static string DataDir { get; private set; } = DefaultDir();

    static string DefaultDir()
    {
        var d = Path.Combine(AppContext.BaseDirectory, "data");
        Directory.CreateDirectory(d);
        return d;
    }

    public static void UseDataDir(string dir)
    {
        Directory.CreateDirectory(dir);
        DataDir = Path.GetFullPath(dir);
    }


    /// <summary>把本次运行自动追加到输出目录同级的 index.md（首行是表头，不存在则创建）。</summary>
    public static void Index(Provenance prov, string outDir, List<Case> agg)
    {
        try
        {
            // 索引永远写仓库根 results/index.md，不受 --out 位置影响
            var index = Path.Combine(Provenance.RepoRoot(), "results", "index.md");
            Directory.CreateDirectory(Path.GetDirectoryName(index)!);
            var cfg = string.Join(" ", prov.Config.Where(kv => kv.Key is not ("harness" or "out" or "data"))
                                                  .Select(kv => $"{kv.Key}={kv.Value}"));
            var suites = prov.Config.GetValueOrDefault("suites", "?");
            var sha = prov.GitSha.Length >= 7 ? prov.GitSha[..7] : prov.GitSha;
            // 记相对仓库根的完整路径：--out 指到 results/ 外时也能定位
            var root = Provenance.RepoRoot();
            var fullOut = Path.GetFullPath(outDir);
            var rel = fullOut.StartsWith(root, StringComparison.OrdinalIgnoreCase)
                ? Path.GetRelativePath(root, fullOut).Replace('\\', '/')
                : fullOut.Replace('\\', '/');
            var row = $"| {prov.RunId} | {sha}{(prov.Dirty ? "*" : "")} | {suites} | {cfg} | {agg.Count} | `{rel}` |";

            var header = "# 基准运行索引\n\n自动生成。新运行插入首个表格顶部；文档引用 run_id，不引用目录名。\n\n" +
                         "| run_id | git | 套件 | 关键配置 | 用例数 | 输出目录 |\n" +
                         "|---|---|---|---|---:|---|\n";
            var lines = File.Exists(index)
                ? File.ReadAllLines(index).ToList()
                : new List<string>();
            // 找到首个表格分隔行，在其后插新行（历史补录段在更下方，不受影响）
            int at = lines.FindIndex(l => l.StartsWith("|---"));
            if (at >= 0) lines.Insert(at + 1, row);
            else { lines = header.TrimEnd('\n').Split('\n').ToList(); lines.Add(row); }
            File.WriteAllLines(index, lines);
        }
        catch (Exception e) { Console.Error.WriteLine($"[index] 写入失败: {e.Message}"); }
    }

    public static double Ns(long t0) => (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency;
    public static double Ms(long t0) => (Stopwatch.GetTimestamp() - t0) * 1e3 / Stopwatch.Frequency;

    /// <summary>每个变体做同样的工作，只换实现；计时覆盖整次操作。</summary>
    public static Case Measure(string suite, string name, int iters, Action body, params (string, double)[] extra)
    {
        for (int i = 0; i < Math.Min(100, Math.Max(2, iters / 8)); i++) body();

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        var lat = new double[iters];
        int g2 = GC.CollectionCount(2);
        long b0 = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < iters; i++)
        {
            long t0 = Stopwatch.GetTimestamp();
            body();
            lat[i] = Ns(t0);
        }
        long b1 = GC.GetAllocatedBytesForCurrentThread();

        return Case.From(suite, name, lat, (b1 - b0) / (double)iters, GC.CollectionCount(2) - g2, extra);
    }

    /// <summary>
    /// 亚微秒级的操作必须批量计时：逐次取时间戳本身就有 50–150 ns，
    /// 会把 27 ns 的字典查找测成 200 ns。
    /// </summary>
    public static Case MeasureBatched(string suite, string name, int batches, int opsPerBatch, Action body,
                                      params (string, double)[] extra)
    {
        for (int i = 0; i < opsPerBatch; i++) body();

        var lat = new double[batches];
        int g2 = GC.CollectionCount(2);
        long b0 = GC.GetAllocatedBytesForCurrentThread();
        for (int b = 0; b < batches; b++)
        {
            long t0 = Stopwatch.GetTimestamp();
            for (int j = 0; j < opsPerBatch; j++) body();
            lat[b] = Ns(t0) / opsPerBatch;
        }
        long b1 = GC.GetAllocatedBytesForCurrentThread();

        return Case.From(suite, name, lat, (b1 - b0) / (double)(batches * opsPerBatch),
                         GC.CollectionCount(2) - g2, extra);
    }

    public static EnvInfo Env() => new(
        RuntimeInformation.OSDescription.Trim(),
        RuntimeInformation.ProcessArchitecture.ToString(),
        Environment.ProcessorCount,
        Environment.Version.ToString(),
        DateTimeOffset.UtcNow.ToString("O"));

    public static double Pct(double[] v, double q)
    {
        var c = (double[])v.Clone();
        Array.Sort(c);
        return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
    }

    public static void TryDelete(string path)
    {
        try { File.Delete(path); } catch { }
    }
}

/// <summary>把非连续 Sequence 拼进连续缓冲，模拟真实写路径。</summary>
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

/// <summary>Pipe 用的固定段池：固定段大小、硬上限、不清零。</summary>
sealed class FixedSegmentPool : MemoryPool<byte>
{
    readonly ConcurrentQueue<Seg2> _free = new();
    readonly int _segSize;
    readonly int _max;
    int _live;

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

        if (_free.TryDequeue(out var s)) return s;

        if (Interlocked.Increment(ref _live) > _max)
        {
            Interlocked.Decrement(ref _live);
            throw new InvalidOperationException($"段池耗尽（上限 {_max}）");
        }
        return new Seg2(this, new byte[_segSize]);
    }

    protected override void Dispose(bool disposing) { }

    internal void Give(Seg2 s) => _free.Enqueue(s);

    internal sealed class Seg2 : IMemoryOwner<byte>
    {
        readonly FixedSegmentPool _owner;
        public Seg2(FixedSegmentPool owner, byte[] arr) { _owner = owner; Array = arr; }
        public byte[] Array { get; }
        public Memory<byte> Memory => Array;
        public void Dispose() => _owner.Give(this);
    }
}

using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;

/// <summary>一条测量结果。指标名用字符串，方便不同量纲的套件共用同一份 JSON。</summary>
sealed class Case
{
    public string Suite { get; init; } = "";
    public string Name { get; init; } = "";
    public Dictionary<string, double> Metrics { get; init; } = new();

    public static Case From(string suite, string name, double[] latNs, double bytesPerOp = 0, int gen2 = 0,
                            params (string key, double val)[] extra)
    {
        if (latNs.Length == 0) return Error(suite, name);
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

static class StoreCommon
{
    /// <summary>磁盘相关数字必须来自 G 盘；默认目录也固定在 G，避免误写系统盘。</summary>
    public static string DataDir { get; private set; } = "G:/bench-data/storebench";

    public static void UseDataDir(string dir)
    {
        var full = Path.GetFullPath(dir);
        if (OperatingSystem.IsWindows())
        {
            var root = Path.GetPathRoot(full);
            if (!string.Equals(root, @"G:\", StringComparison.OrdinalIgnoreCase))
                throw new ArgumentException($"基准数据必须在 G 盘，当前为 {root}（{full}）");
        }
        Directory.CreateDirectory(full);
        DataDir = full;
    }

    static readonly List<string> _created = new();
    static readonly List<IDisposable> _disposables = new();

    /// <summary>登记需要延后释放的对象（如 FASTER 的 Settings/LogDevice），退出前统一 Dispose。</summary>
    public static T Track<T>(T disposable) where T : IDisposable
    {
        lock (_disposables) _disposables.Add(disposable);
        return disposable;
    }

    /// <summary>每轮/每个变体使用独立目录，避免 FASTER 的 commit 文件互相污染。</summary>
    public static string NewDir(string prefix)
    {
        var path = Path.Combine(DataDir, $"{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        lock (_created) _created.Add(path);
        return path;
    }

    /// <summary>
    /// 删除本次进程创建的临时目录。FASTER/WAL 的文件句柄有时在 Dispose 后还会短暂占用，
    /// 所以这里重试 + 清只读属性 + 触发一次 finalizer；最终失败会打日志，不再静默留下几十 GB。
    /// </summary>
    public static void TryDeleteDir(string path, bool quiet = true)
    {
        for (int attempt = 0; attempt < 5; attempt++)
        {
            try
            {
                if (!Directory.Exists(path))
                {
                    lock (_created) _created.Remove(path);
                    return;
                }
                Directory.Delete(path, recursive: true);
                lock (_created) _created.Remove(path);
                return;
            }
            catch (Exception e)
            {
                if (attempt == 4)
                {
                    if (!quiet)
                        Console.Error.WriteLine($"[cleanup] 删除失败，请手动处理: {path} ({e.GetType().Name}: {e.Message})");
                    return;
                }
                try
                {
                    foreach (var f in Directory.EnumerateFiles(path, "*", SearchOption.AllDirectories))
                    {
                        try { File.SetAttributes(f, FileAttributes.Normal); } catch { }
                    }
                }
                catch { }
                GC.Collect();
                GC.WaitForPendingFinalizers();
                Thread.Sleep(100 * (attempt + 1));
            }
        }
    }

    /// <summary>进程退出前兜底：只删本进程 NewDir 创建过的目录，绝不碰用户已有数据。</summary>
    public static void CleanupAll()
    {
        IDisposable[] disposables;
        lock (_disposables) { disposables = _disposables.ToArray(); _disposables.Clear(); }
        foreach (var d in disposables) { try { d.Dispose(); } catch { } }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        string[] paths;
        lock (_created) paths = _created.ToArray();
        foreach (var p in paths) TryDeleteDir(p, quiet: false);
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

    /// <summary>逐次计时，适合单条操作 &gt;= 若干微秒的场景（写文件、日志）。</summary>
    public static Case Measure(string suite, string name, int iters, Action<int> body,
                               params (string, double)[] extra)
    {
        Console.Error.WriteLine($"    -> {suite}/{name}");
        for (int i = 0; i < Math.Min(100, Math.Max(2, iters / 20)); i++) body(i);

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        var lat = new double[iters];
        int g2 = GC.CollectionCount(2);
        long b0 = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < iters; i++)
        {
            long t0 = Stopwatch.GetTimestamp();
            body(i);
            lat[i] = Ns(t0);
        }
        long b1 = GC.GetAllocatedBytesForCurrentThread();

        double avgNs = lat.Average();
        return Case.From(suite, name, lat, (b1 - b0) / (double)iters, GC.CollectionCount(2) - g2,
            [.. extra, ("msg_per_s", 1e9 / avgNs)]);
    }

    /// <summary>批量写入场景：计时覆盖一批，p50/p99 折算到每条，避免时间戳开销污染亚微秒操作。</summary>
    public static Case MeasureBatched(string suite, string name, int batches, int opsPerBatch, Action<int> body,
                                      params (string, double)[] extra)
        => BatchedCore(suite, name, batches, opsPerBatch, body, -1, () => { }, extra);

    /// <summary>带预热后回调的版本：用于清零 bad/pending 这类跨轮累计计数器。</summary>
    public static Case MeasureBatched(string suite, string name, int batches, int opsPerBatch, Action<int> body,
                                      Action afterWarmup, params (string, double)[] extra)
        => BatchedCore(suite, name, batches, opsPerBatch, body, -1, afterWarmup, extra);

    /// <summary>
    /// 完全不预热。只给"追加是顺序追加、预热会真实落盘并污染内容校验"的引擎用（如 Surgewave）：
    /// 调用方需自行在另一个目录里做 JIT 预热，保证正式测量从空日志的第 0 批开始。
    /// </summary>
    public static Case MeasureBatchedCold(string suite, string name, int batches, int opsPerBatch, Action<int> body,
                                          params (string, double)[] extra)
        => BatchedCore(suite, name, batches, opsPerBatch, body, 0, () => { }, extra);

    static Case BatchedCore(string suite, string name, int batches, int opsPerBatch, Action<int> body,
                            int warmupBatches, Action afterWarmup, (string, double)[] extra)
    {
        Console.Error.WriteLine($"    -> {suite}/{name}");
        // 预热批次必须夹在 [0, batches) 内；否则小 batches 会写到正式范围之外
        int warmup = warmupBatches >= 0
            ? Math.Min(batches, warmupBatches)
            : Math.Min(batches, Math.Min(32, Math.Max(2, batches / 20)));
        for (int i = 0; i < warmup; i++) body(i);
        afterWarmup();

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        var lat = new double[batches];
        int g2 = GC.CollectionCount(2);
        long b0 = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < batches; i++)
        {
            long t0 = Stopwatch.GetTimestamp();
            body(i);
            lat[i] = Ns(t0) / opsPerBatch;
        }
        long b1 = GC.GetAllocatedBytesForCurrentThread();

        double avgNs = lat.Average();
        return Case.From(suite, name, lat, (b1 - b0) / (double)(batches * opsPerBatch),
                         GC.CollectionCount(2) - g2,
                         [.. extra, ("msg_per_s", 1e9 / avgNs)]);
    }

    /// <summary>一次性动作（commit / checkpoint / recovery）的墙钟时间。不能 warmup：状态会被改变。</summary>
    public static Case Once(string suite, string name, Action body, params (string, double)[] extra)
    {
        Console.Error.WriteLine($"    -> {suite}/{name}");
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        long b0 = GC.GetAllocatedBytesForCurrentThread();
        long t0 = Stopwatch.GetTimestamp();
        body();
        double ns = Ns(t0);
        long b1 = GC.GetAllocatedBytesForCurrentThread();
        return Case.From(suite, name, [ns], b1 - b0, 0, extra);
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

    public static string Human(double ns)
    {
        if (ns < 1_000) return $"{ns:F0} ns";
        if (ns < 1_000_000) return $"{ns / 1_000:F1} us";
        if (ns < 1_000_000_000) return $"{ns / 1_000_000:F2} ms";
        return $"{ns / 1_000_000_000:F2} s";
    }

    public static string Tail(this Case c, params string[] keys)
    {
        var sb = new StringBuilder();
        foreach (var k in keys)
            if (c.Metrics.TryGetValue(k, out var v)) sb.Append($"{k}={v:G5} ");
        return sb.ToString().TrimEnd();
    }
}

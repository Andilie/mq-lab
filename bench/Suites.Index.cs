using System.Collections.Frozen;
using System.Diagnostics;

static partial class Suites
{
    // ==================== 6) 索引结构 ====================

    const int IndexN = 1_000_000;
    const int IndexQ = 100_000;

    public static List<Case> Index()
    {
        var res = new List<Case>();

        var keys = new long[IndexN];
        for (int i = 0; i < IndexN; i++) keys[i] = i * 2L;      // 有序、稀疏

        // Zipf 式查询：多数落在前部（贴近真实热点分布）
        var queries = new long[IndexQ];
        for (int i = 0; i < IndexQ; i++)
        {
            double u = Random.Shared.NextDouble();
            int idx = (int)(IndexN * Math.Pow(u, 2.5));
            queries[i] = keys[Math.Clamp(idx, 0, IndexN - 1)];
        }

        int cursor = -1;
        long NextQ()
        {
            if (++cursor >= IndexQ) cursor = 0;   // 用比较代替取模：idiv 约 20–40 周期，会污染 30 ns 级的测量
            return queries[cursor];
        }

        // ---- 构建 ----
        long m0 = GC.GetTotalMemory(true);
        var dict = new Dictionary<long, int>(IndexN);
        for (int i = 0; i < IndexN; i++) dict[keys[i]] = i;
        double dictMb = (GC.GetTotalMemory(true) - m0) / 1048576.0;

        long m1 = GC.GetTotalMemory(true);
        var frozen = dict.ToFrozenDictionary();
        double frozenMb = (GC.GetTotalMemory(true) - m1) / 1048576.0;

        long m2 = GC.GetTotalMemory(true);
        var snapshot = (long[])keys.Clone();
        double arrMb = (GC.GetTotalMemory(true) - m2) / 1048576.0;
        GC.KeepAlive(snapshot);

        // ---- 查找（批量计时：单次取时间戳的开销会把 27 ns 测成 200 ns） ----
        int sink = 0;
        res.Add(Common.MeasureBatched("index", "Dictionary 查找", 200, 1000, () =>
        {
            sink ^= dict[NextQ()];
        }));

        res.Add(Common.MeasureBatched("index", "FrozenDictionary 查找", 200, 1000, () =>
        {
            sink ^= frozen[NextQ()];
        }));

        res.Add(Common.MeasureBatched("index", "有序数组二分查找", 200, 1000, () =>
        {
            sink ^= Floor(keys, NextQ());
        }));

        if (sink == int.MinValue) Console.Error.WriteLine("keep alive");

        // ---- 构建与替换 ----
        res.Add(BuildCase("Dictionary 构建", dictMb, () =>
        {
            var d = new Dictionary<long, int>(IndexN);
            for (int i = 0; i < IndexN; i++) d[keys[i]] = i;
            return d;
        }));

        res.Add(BuildCase("FrozenDictionary 构建", frozenMb, () => dict.ToFrozenDictionary()));

        res.Add(BuildCase("有序数组快照复制", arrMb, () => (long[])keys.Clone()));

        return res;
    }

    static Case BuildCase(string name, double mb, Func<object> build, int reps = 3)
    {
        var lat = new double[reps];
        object? last = null;
        for (int r = 0; r < reps; r++)
        {
            long t0 = Stopwatch.GetTimestamp();
            last = build();
            lat[r] = Common.Ns(t0);
        }
        GC.KeepAlive(last);
        return Case.From("index", name, lat, 0, 0, ("MB", mb));
    }

    static int Floor(long[] a, long key)
    {
        int lo = 0, hi = a.Length - 1, ans = 0;
        while (lo <= hi)
        {
            int mid = (lo + hi) >> 1;
            if (a[mid] <= key) { ans = mid; lo = mid + 1; }
            else hi = mid - 1;
        }
        return ans;
    }
}

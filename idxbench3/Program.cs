using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Diagnostics;

const int N = 1_000_000;
const int ProbeCount = 1_000_000;
const int PerBatch = 1000;
const double Alpha = 1.1;   // Zipf 偏斜

static double Pct(double[] a, double q)
{
    var c = (double[])a.Clone();
    Array.Sort(c);
    return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
}

// ---------- 数据：稀疏递增 key ----------
var keys = new long[N];
var vals = new int[N];
for (int i = 0; i < N; i++) { keys[i] = (long)i * 7 + 3; vals[i] = i & 511; }

// ---------- Zipf 采样（CDF + 二分） ----------
var cdf = new double[N];
double sum = 0;
for (int i = 0; i < N; i++) { sum += 1.0 / Math.Pow(i + 1, Alpha); cdf[i] = sum; }
var rnd = new Random(42);
var probes = new long[ProbeCount];
for (int p = 0; p < ProbeCount; p++)
{
    double u = rnd.NextDouble() * sum;
    int lo = 0, hi = N - 1;
    while (lo < hi) { int mid = (lo + hi) >> 1; if (cdf[mid] < u) lo = mid + 1; else hi = mid; }
    probes[p] = keys[lo];
}
Console.WriteLine($"N={N:N0}  probes={ProbeCount:N0}  Zipf α={Alpha}  (前 1% 的 key 占多数请求)");

// ---------- 1. 有序数组 + 二分 ----------
long m0 = GC.GetTotalMemory(true);
var sw = Stopwatch.StartNew();
var dict = new Dictionary<long, int>(N);
for (int i = 0; i < N; i++) dict[keys[i]] = vals[i];
sw.Stop();
long m1 = GC.GetTotalMemory(true);
Console.WriteLine($"[Dictionary]      构建 {sw.ElapsedMilliseconds,5} ms   内存 {(m1 - m0) / 1024.0 / 1024.0,6:F1} MB");

var sw2 = Stopwatch.StartNew();
var frozen = dict.ToFrozenDictionary();
sw2.Stop();
long m2 = GC.GetTotalMemory(true);
Console.WriteLine($"[FrozenDictionary]构建 {sw2.ElapsedMilliseconds,5} ms   内存 {(m2 - m1) / 1024.0 / 1024.0,6:F1} MB");

var samples = new double[PerBatch];
int checksum = 0;

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < ProbeCount / PerBatch; i++)
        acc += Array.BinarySearch(keys, probes[b * (ProbeCount / PerBatch) + i]);
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / (ProbeCount / PerBatch);
    checksum ^= acc;
}
Console.WriteLine($"数组二分          p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < ProbeCount / PerBatch; i++)
    {
        if (dict.TryGetValue(probes[b * (ProbeCount / PerBatch) + i], out int v)) acc += v;
    }
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / (ProbeCount / PerBatch);
    checksum ^= acc;
}
Console.WriteLine($"Dictionary        p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < ProbeCount / PerBatch; i++)
    {
        if (frozen.TryGetValue(probes[b * (ProbeCount / PerBatch) + i], out int v)) acc += v;
    }
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / (ProbeCount / PerBatch);
    checksum ^= acc;
}
Console.WriteLine($"FrozenDictionary  p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

// ---------- 2. 并发读 ----------
int threads = 8, perThread = 100_000;
foreach (var (name, lookup) in new (string, Func<long, int>)[]
{
    ("数组二分  ", k => Array.BinarySearch(keys, k)),
    ("Frozen    ", k => frozen.TryGetValue(k, out int v) ? v : -1),
    ("Dictionary", k => dict.TryGetValue(k, out int v) ? v : -1),
})
{
    var wall = Stopwatch.StartNew();
    var tasks = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
    {
        var r = new Random(t);
        int acc = 0;
        for (int i = 0; i < perThread; i++) acc += lookup(probes[r.Next(ProbeCount)]);
        checksum ^= acc;
    })).ToArray();
    Task.WaitAll(tasks);
    wall.Stop();
    Console.WriteLine($"并发 {name}  {threads * perThread / wall.Elapsed.TotalSeconds / 1e6,5:F2} M ops/s");
}

// ---------- 3. 更新成本：Frozen 必须整表重建 ----------
sw.Restart();
var f2 = dict.ToFrozenDictionary();
sw.Stop();
Console.WriteLine($"Frozen 重建一次   {sw.ElapsedMilliseconds,5} ms   (每次任何变更都要重建)");

// ---------- 4. ImmutableSortedDictionary 有无前驱查询 ----------
var isd = ImmutableSortedDictionary.CreateRange(dict);
Console.WriteLine($"ImmutableSortedDictionary 条目数 {isd.Count:N0}，是否有 floor/ceiling API: 无（需自行用 GetViewBetween 模拟）");

Console.WriteLine($"checksum={checksum}");

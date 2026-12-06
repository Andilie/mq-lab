using System.Collections.Frozen;
using System.Diagnostics;
using System.Text;

const int N = 1_000_000;
const int ProbeCount = 1_000_000;
const int PerBatch = 1000;
const double Alpha = 1.1;

static double Pct(double[] a, double q)
{
    var c = (double[])a.Clone();
    Array.Sort(c);
    return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
}

// 现实 key：tenant/ns/topic，定宽保证字典序 == 索引序
var keys = new string[N];
long mk0 = GC.GetTotalMemory(true);
for (int i = 0; i < N; i++) keys[i] = $"tenant{i / 100:D3}/ns{i % 100:D2}/topic{i:D9}";
long mk1 = GC.GetTotalMemory(true);
Console.WriteLine($"N={N:N0}  key 长度={keys[0].Length}  key 数组内存={(mk1 - mk0) / 1024.0 / 1024.0:F0} MB");
Console.WriteLine($"  首: {keys[0]}");
Console.WriteLine($"  末: {keys[N - 1]}");

// 有序性自检
bool sorted = true;
for (int i = 1; i < N && sorted; i += 997) if (string.CompareOrdinal(keys[i - 1], keys[i]) >= 0) sorted = false;
Console.WriteLine($"  有序自检: {sorted}");

// Zipf 采样
var cdf = new double[N];
double sum = 0;
for (int i = 0; i < N; i++) { sum += 1.0 / Math.Pow(i + 1, Alpha); cdf[i] = sum; }
var rnd = new Random(42);
var probes = new string[ProbeCount];
for (int p = 0; p < ProbeCount; p++)
{
    double u = rnd.NextDouble() * sum;
    int lo = 0, hi = N - 1;
    while (lo < hi) { int mid = (lo + hi) >> 1; if (cdf[mid] < u) lo = mid + 1; else hi = mid; }
    probes[p] = keys[lo];
}

// 1. Dictionary<string,int>
long m0 = GC.GetTotalMemory(true);
var sw = Stopwatch.StartNew();
var dict = new Dictionary<string, int>(N, StringComparer.Ordinal);
for (int i = 0; i < N; i++) dict[keys[i]] = i & 511;
sw.Stop();
long m1 = GC.GetTotalMemory(true);
Console.WriteLine($"[Dictionary]       构建 {sw.ElapsedMilliseconds,5} ms  内存 {(m1 - m0) / 1024.0 / 1024.0,6:F1} MB");

// 2. FrozenDictionary<string,int>
var sw2 = Stopwatch.StartNew();
var frozen = dict.ToFrozenDictionary(StringComparer.Ordinal);
sw2.Stop();
long m2 = GC.GetTotalMemory(true);
Console.WriteLine($"[FrozenDictionary] 构建 {sw2.ElapsedMilliseconds,5} ms  内存 {(m2 - m1) / 1024.0 / 1024.0,6:F1} MB");

// 3. 有序数组 + 序数二分
static int FindOrdinal(string[] a, string target)
{
    int lo = 0, hi = a.Length - 1, ans = -1;
    while (lo <= hi)
    {
        int mid = (lo + hi) >> 1;
        if (string.CompareOrdinal(a[mid], target) <= 0) { ans = mid; lo = mid + 1; }
        else hi = mid - 1;
    }
    return ans;
}

var samples = new double[PerBatch];
int checksum = 0;
int per = ProbeCount / PerBatch;

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) acc += FindOrdinal(keys, probes[b * per + i]);
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"有序数组二分       p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) { if (dict.TryGetValue(probes[b * per + i], out int v)) acc += v; }
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"Dictionary         p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) { if (frozen.TryGetValue(probes[b * per + i], out int v)) acc += v; }
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"FrozenDictionary   p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

// 并发
int threads = 8, perThread = 100_000;
foreach (var (name, lookup) in new (string, Func<string, int>)[]
{
    ("有序数组  ", k => FindOrdinal(keys, k)),
    ("Dictionary", k => dict.TryGetValue(k, out int v) ? v : -1),
    ("Frozen    ", k => frozen.TryGetValue(k, out int v) ? v : -1),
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

// 变更后重建成本
sw.Restart();
var f2 = dict.ToFrozenDictionary(StringComparer.Ordinal);
sw.Stop();
Console.WriteLine($"Frozen 重建一次    {sw.ElapsedMilliseconds,5} ms");

sw.Restart();
var arr2 = (string[])keys.Clone();
sw.Stop();
Console.WriteLine($"数组复制一次       {sw.Elapsed.TotalMilliseconds,5:F1} ms   (不可变快照替换)");
Console.WriteLine($"checksum={checksum}");

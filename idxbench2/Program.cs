using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;

const int Ranges = 1_000_000;
const int BucketCount = 256;
const int BucketSize = Ranges / BucketCount;
const int KeyLen = 25;
const int SampleBatches = 1000;
const int PerBatch = 1000;

static double Pct(double[] a, double q)
{
    var copy = (double[])a.Clone();
    Array.Sort(copy);
    return copy[Math.Clamp((int)(q * (copy.Length - 1)), 0, copy.Length - 1)];
}

static void FillKey(int j, Span<byte> dst)
{
    dst[0] = (byte)(j / BucketSize);
    int v = j;
    for (int p = KeyLen - 1; p >= 1; p--) { dst[p] = (byte)('0' + v % 10); v /= 10; }
}

static int FindArray(byte[][] keys, ReadOnlySpan<byte> target)
{
    int lo = 0, hi = keys.Length - 1, ans = -1;
    while (lo <= hi)
    {
        int mid = (lo + hi) >> 1;
        if (keys[mid].AsSpan().SequenceCompareTo(target) <= 0) { ans = mid; lo = mid + 1; }
        else hi = mid - 1;
    }
    return ans;
}

static int FindArena(byte[] data, int baseOff, int stride, int count, ReadOnlySpan<byte> target)
{
    int lo = 0, hi = count - 1, ans = -1;
    while (lo <= hi)
    {
        int mid = (lo + hi) >> 1;
        if (data.AsSpan(baseOff + mid * stride, stride).SequenceCompareTo(target) <= 0) { ans = mid; lo = mid + 1; }
        else hi = mid - 1;
    }
    return ans;
}

[MethodImpl(MethodImplOptions.NoInlining)]
static int Sink(int v) => v;

Console.WriteLine($"cores={Environment.ProcessorCount}  ranges={Ranges:N0}  buckets={BucketCount}  key={KeyLen}B");

Span<byte> kb = stackalloc byte[KeyLen];
FillKey(0, kb);
Console.WriteLine($"首 key     : {Convert.ToHexString(kb)}");
FillKey(Ranges - 1, kb);
Console.WriteLine($"末 key     : {Convert.ToHexString(kb)}  (应与首 key 严格递增)");

long m0 = GC.GetTotalMemory(true);
var objKeys = new byte[Ranges][];
for (int i = 0; i < Ranges; i++)
{
    var k = new byte[KeyLen];
    FillKey(i, k);
    objKeys[i] = k;
}
long m1 = GC.GetTotalMemory(true);
Console.WriteLine($"内存 对象数组: {(m1 - m0) / 1024.0 / 1024.0,7:F1} MB  ({(m1 - m0) * 1.0 / Ranges,5:F0} B/条)");

long m2 = GC.GetTotalMemory(true);
var arena = new byte[(long)Ranges * KeyLen];
for (int i = 0; i < Ranges; i++) FillKey(i, arena.AsSpan(i * KeyLen, KeyLen));
long m3 = GC.GetTotalMemory(true);
Console.WriteLine($"内存 Arena   : {(m3 - m2) / 1024.0 / 1024.0,7:F1} MB  ({(m3 - m2) * 1.0 / Ranges,5:F0} B/条)");

var probes = new int[SampleBatches * PerBatch];
var rnd = new Random(42);
for (int i = 0; i < probes.Length; i++) probes[i] = rnd.Next(Ranges);

var s = new double[SampleBatches];
int checksum = 0;
for (int b = 0; b < SampleBatches; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < PerBatch; i++)
    {
        FillKey(probes[b * PerBatch + i], kb);
        acc += FindArray(objKeys, kb);
    }
    s[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / PerBatch;
    checksum ^= acc;
}
Console.WriteLine($"查找 对象数组: p50 {Pct(s, 0.5),7:F0} ns  p99 {Pct(s, 0.99),7:F0} ns");

for (int b = 0; b < SampleBatches; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < PerBatch; i++)
    {
        FillKey(probes[b * PerBatch + i], kb);
        acc += FindArena(arena, kb[0] * BucketSize * KeyLen, KeyLen, BucketSize, kb);
    }
    s[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / PerBatch;
    checksum ^= acc;
}
Console.WriteLine($"查找 分桶Arena: p50 {Pct(s, 0.5),7:F0} ns  p99 {Pct(s, 0.99),7:F0} ns  (含 key 重建 + 桶定位)");

int threads = 8, perThread = 100_000;
var buckets = new byte[BucketCount][];
for (int i = 0; i < BucketCount; i++)
{
    buckets[i] = new byte[BucketSize * KeyLen];
    Array.Copy(arena, (long)i * BucketSize * KeyLen, buckets[i], 0, buckets[i].Length);
}
var lat = new double[threads][];
var wall = Stopwatch.StartNew();
var tasks = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
{
    var local = new double[perThread];
    var r = new Random(t);
    Span<byte> key = stackalloc byte[KeyLen];
    int acc = 0;
    for (int i = 0; i < perThread; i++)
    {
        FillKey(r.Next(Ranges), key);
        long t0 = Stopwatch.GetTimestamp();
        acc += FindArena(buckets[key[0]], 0, KeyLen, BucketSize, key);
        local[i] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency;
    }
    lat[t] = local;
    Sink(acc);
})).ToArray();
Task.WaitAll(tasks);
wall.Stop();
var flat = lat.SelectMany(x => x).ToArray();
Console.WriteLine($"并发 8 线程  : {threads * perThread / wall.Elapsed.TotalSeconds / 1e6,5:F2} M ops/s  p50 {Pct(flat, 0.5),6:F0} ns  p99 {Pct(flat, 0.99),7:F0} ns");

var sw = Stopwatch.StartNew();
var copyBucket = new byte[BucketSize * KeyLen];
Array.Copy(arena, 0, copyBucket, 0, copyBucket.Length);
sw.Stop();
double bucketMs = sw.Elapsed.TotalMilliseconds;
Console.WriteLine($"更新 单桶复制: {bucketMs,7:F2} ms  ({BucketSize:N0} 条, {copyBucket.Length / 1024.0 / 1024.0:F2} MB)");

sw.Restart();
var copyAll = new byte[arena.Length];
Array.Copy(arena, 0, copyAll, 0, arena.Length);
sw.Stop();
double allMs = sw.Elapsed.TotalMilliseconds;
Console.WriteLine($"更新 整表复制: {allMs,7:F2} ms  ({Ranges:N0} 条, {arena.Length / 1024.0 / 1024.0:F2} MB)");
Console.WriteLine($"failover 批量改 1000 条: 分桶 {bucketMs * 1000,7:F0} ms  vs  整表 {allMs * 1000,7:F0} ms");
Console.WriteLine($"checksum={checksum}");

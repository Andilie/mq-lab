using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

const int Ranges = 100_000;          // 元数据：10 万条 range
const int Topics = 100_000;          // 10 万 topic
const int SparsePerSeg = 250_000;    // 1GB 段 / 4KB 间隔
const int Lookups = 1_000_000;

static double Pct(double[] a, double q)
{
    Array.Sort(a);
    return a[Math.Clamp((int)(q * (a.Length - 1)), 0, a.Length - 1)];
}

static string Key(int i) => $"t{i / 10:D5}:{i % 10:D2}:{i:D12}";

Console.WriteLine($"cores={Environment.ProcessorCount}, gc={(System.Runtime.GCSettings.IsServerGC ? "server" : "workstation")}");

// ---------- A. 有序 range map 查找（v2 key-range 场景） ----------
var starts = new string[Ranges];
var ends = new string[Ranges];
var owners = new int[Ranges];
for (int i = 0; i < Ranges; i++)
{
    starts[i] = Key(i * 10);
    ends[i] = Key(i * 10 + 9);
    owners[i] = i % 512;
}
var probe = new string[Lookups];
var rnd = new Random(42);
for (int i = 0; i < Lookups; i++) probe[i] = Key(rnd.Next(Ranges * 10));

long memBefore = GC.GetTotalMemory(true);
var samples = new double[1000];
for (int s = 0; s < samples.Length; s++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < 1000; i++)
    {
        var k = probe[s * 1000 + i];
        int lo = 0, hi = Ranges - 1, ans = -1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >> 1;
            if (string.CompareOrdinal(starts[mid], k) <= 0) { ans = mid; lo = mid + 1; }
            else hi = mid - 1;
        }
        if (ans >= 0 && string.CompareOrdinal(k, ends[ans]) <= 0) acc += owners[ans];
    }
    samples[s] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / 1000.0;
}
Console.WriteLine($"A 有序range查找  : p50 {Pct(samples, 0.5),8:F0} ns  p99 {Pct(samples, 0.99),8:F0} ns   (n={Ranges:N0})");

// ---------- B. 哈希路由（v1 固定分区场景） ----------
var shard = new int[Topics];
for (int i = 0; i < Topics; i++) shard[i] = i % 4096;
var topics = new int[Lookups];
for (int i = 0; i < Lookups; i++) topics[i] = rnd.Next(Topics);

for (int s = 0; s < samples.Length; s++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < 1000; i++) acc += shard[topics[s * 1000 + i]];
    samples[s] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / 1000.0;
}
Console.WriteLine($"B 哈希路由       : p50 {Pct(samples, 0.5),8:F0} ns  p99 {Pct(samples, 0.99),8:F0} ns   (n={Topics:N0})");

// ---------- C. 稀疏 offset 索引（二分） ----------
var relOff = new long[SparsePerSeg];
var filePos = new long[SparsePerSeg];
for (int i = 0; i < SparsePerSeg; i++) { relOff[i] = (long)i * 1024; filePos[i] = (long)i * 4096; }
var targets = new long[Lookups];
for (int i = 0; i < Lookups; i++) targets[i] = (long)rnd.Next(SparsePerSeg) * 1024 + rnd.Next(1024);

for (int s = 0; s < samples.Length; s++)
{
    long t0 = Stopwatch.GetTimestamp();
    long acc = 0;
    for (int i = 0; i < 1000; i++)
    {
        int idx = Array.BinarySearch(relOff, targets[s * 1000 + i]);
        if (idx < 0) idx = ~idx - 1;
        if (idx >= 0) acc += filePos[idx];
    }
    samples[s] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / 1000.0;
}
Console.WriteLine($"C 稀疏索引二分   : p50 {Pct(samples, 0.5),8:F0} ns  p99 {Pct(samples, 0.99),8:F0} ns   (n={SparsePerSeg:N0}/段)");

long memAfter = GC.GetTotalMemory(true);
Console.WriteLine($"  索引结构托管内存: {(memAfter - memBefore) / 1024.0 / 1024.0:F1} MB（含测试数据）");

// ---------- D. 完整 fetch 模拟：索引 + 64KB 读 ----------
string segPath = Path.Combine("G:/mq-lab/idxbench", "seg.bin");
const long SegSize = 256L * 1024 * 1024;
const int ReadBytes = 64 * 1024;
using (var fs = new FileStream(segPath, FileMode.Create, FileAccess.Write, FileShare.None))
{
    fs.SetLength(SegSize);
}
using var handle = File.OpenHandle(segPath, FileMode.Open, FileAccess.Read, FileShare.Read);
Memory<byte> buf = new byte[ReadBytes];

// 预热
for (int i = 0; i < 200; i++) RandomAccess.Read(handle, buf.Span, (long)rnd.Next((int)(SegSize - ReadBytes)));

var fetchSamples = new double[500];
for (int s = 0; s < fetchSamples.Length; s++)
{
    long t0 = Stopwatch.GetTimestamp();
    for (int i = 0; i < 20; i++)
    {
        int idx = Array.BinarySearch(relOff, targets[(s * 20 + i) % Lookups]);
        if (idx < 0) idx = ~idx - 1;
        long pos = filePos[Math.Clamp(idx, 0, SparsePerSeg - 1)] % (SegSize - ReadBytes);
        RandomAccess.Read(handle, buf.Span, pos);
    }
    fetchSamples[s] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / 20.0;
}
Console.WriteLine($"D fetch(64KB)    : p50 {Pct(fetchSamples, 0.5) / 1000,8:F1} us  p99 {Pct(fetchSamples, 0.99) / 1000,8:F1} us   (256MB 段，页缓存热)");

// ---------- E. 快照：写 10 万条 range + 恢复 ----------
string snap = Path.Combine("G:/mq-lab/idxbench", "snap.bin");
var sw = Stopwatch.StartNew();
using (var f = new FileStream(snap, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20))
using (var w = new BinaryWriter(f))
{
    w.Write(Ranges);
    for (int i = 0; i < Ranges; i++)
    {
        w.Write(starts[i]); w.Write(ends[i]); w.Write(owners[i]);
    }
    f.Flush(true);
}
sw.Stop();
double writeMs = sw.Elapsed.TotalMilliseconds;
sw.Restart();
using (var f = new FileStream(snap, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 20))
using (var r = new BinaryReader(f))
{
    int n = r.ReadInt32();
    for (int i = 0; i < n; i++) { r.ReadString(); r.ReadString(); r.ReadInt32(); }
}
sw.Stop();
Console.WriteLine($"E 快照/恢复      : 写 {writeMs:F1} ms，读 {(double)sw.Elapsed.TotalMilliseconds:F1} ms（10 万条 range，{(new FileInfo(snap).Length / 1024.0 / 1024.0):F1} MB）");

File.Delete(segPath);
File.Delete(snap);
Console.WriteLine("done");

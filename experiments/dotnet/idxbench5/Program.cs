using System.Buffers;
using System.Diagnostics;

const int KeyLen = 29;
const int Iterations = 1_000_000;
const int PerBatch = 1000;

static double Pct(double[] a, double q)
{
    var c = (double[])a.Clone();
    Array.Sort(c);
    return c[Math.Clamp((int)(q * (c.Length - 1)), 0, c.Length - 1)];
}

static int CompareSegment(in ReadOnlySequence<byte> seq, ReadOnlySpan<byte> other)
{
    if (seq.IsSingleSegment) return seq.FirstSpan.SequenceCompareTo(other);

    var reader = new SequenceReader<byte>(seq);
    int i = 0;
    while (reader.TryRead(out byte b))
    {
        if (i >= other.Length) return 1;
        int d = b.CompareTo(other[i]);
        if (d != 0) return d;
        i++;
    }
    return i.CompareTo(other.Length);
}

var target = new byte[KeyLen];
for (int i = 0; i < KeyLen; i++) target[i] = (byte)('a' + i % 26);

// 1) 连续 Span
var contiguous = (byte[])target.Clone();
// 2) 单段 Sequence（模拟已连续的数据）
var oneSeg = new ReadOnlySequence<byte>(new ReadOnlyMemory<byte>(contiguous));
// 3) 三段 Sequence（模拟跨网络包/跨段读取）
var seg0 = new Seg(contiguous.AsMemory(0, 10));
var seg1 = seg0.Append(contiguous.AsMemory(10, 10));
var seg2 = seg1.Append(contiguous.AsMemory(20, KeyLen - 20));
var threeSeg = new ReadOnlySequence<byte>(seg0, 0, seg2, seg2.Memory.Length);

Console.WriteLine($"keyLen={KeyLen}  三段切分: 10 + 10 + {KeyLen - 20}");

var samples = new double[PerBatch];
int checksum = 0;
int per = Iterations / PerBatch;

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) acc += contiguous.AsSpan().SequenceCompareTo(target);
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"A 连续 Span       p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) acc += CompareSegment(oneSeg, target);
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"B 单段 Sequence   p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns  (TryGetSpan 命中)");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++) acc += CompareSegment(threeSeg, target);
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"C 三段 Sequence   p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns  (逐段回退)");

for (int b = 0; b < PerBatch; b++)
{
    long t0 = Stopwatch.GetTimestamp();
    int acc = 0;
    for (int i = 0; i < per; i++)
    {
        var arr = threeSeg.ToArray();       // 朴素做法：先拼成连续
        acc += arr.AsSpan().SequenceCompareTo(target);
    }
    samples[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / per;
    checksum ^= acc;
}
Console.WriteLine($"D 三段 ToArray    p50 {Pct(samples, 0.5),6:F1} ns  p99 {Pct(samples, 0.99),6:F1} ns  (分配 + 拷贝)");

long alloc = GC.GetAllocatedBytesForCurrentThread();
Console.WriteLine($"checksum={checksum}");

sealed class Seg : ReadOnlySequenceSegment<byte>
{
    public Seg(ReadOnlyMemory<byte> m) { Memory = m; }
    public Seg Append(ReadOnlyMemory<byte> m)
    {
        var s = new Seg(m) { RunningIndex = RunningIndex + Memory.Length };
        Next = s;
        return s;
    }
}

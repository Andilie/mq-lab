using System.Collections.Concurrent;
using System.Diagnostics;

const int MsgSize = 1024;
const int Writers = 4;
const int DurationMs = 3000;
const int MaxInFlight = 256;

Console.WriteLine($"group commit: {Writers} writers x 1KB, in-flight cap {MaxInFlight}/writer, {DurationMs} ms per run");
Console.WriteLine();
Console.WriteLine(" flush interval |    msg/s |    MB/s |    p50 |    p99 |   p999");
Console.WriteLine("----------------|----------|---------|--------|--------|-------");

int[] intervals = { 0, 1, 5, 20, 50 };
foreach (int ms in intervals)
{
    var (msgPerSec, p50, p99, p999) = await Run(ms);
    Console.WriteLine($"{ms,14} | {msgPerSec,8:F0} | {msgPerSec * MsgSize / 1024.0 / 1024.0,7:F0} | {p50,6:F2} | {p99,6:F2} | {p999,7:F2}");
}

async Task<(double, double, double, double)> Run(int intervalMs)
{
    Directory.CreateDirectory("datagc");
    var streams = new FileStream[Writers];
    var pending = new ConcurrentQueue<long>[Writers];
    var inflight = new int[Writers];
    for (int i = 0; i < Writers; i++)
    {
        string p = Path.Combine("datagc", $"w{i}.log");
        if (File.Exists(p)) File.Delete(p);
        streams[i] = new FileStream(p, FileMode.CreateNew, FileAccess.Write, FileShare.Read, 1 << 16, FileOptions.None);
        pending[i] = new ConcurrentQueue<long>();
    }

    var lat = new List<double>(1 << 19);
    var latLock = new object();
    void Record(IEnumerable<long> stamps, long ackAt)
    {
        lock (latLock)
            foreach (long t0 in stamps)
                lat.Add((ackAt - t0) * 1000.0 / Stopwatch.Frequency);
    }

    using var stop = new CancellationTokenSource();

    var writerTasks = Enumerable.Range(0, Writers).Select(i => Task.Run(() =>
    {
        Memory<byte> msg = new byte[MsgSize];
        Random.Shared.NextBytes(msg.Span);
        while (!stop.IsCancellationRequested)
        {
            if (intervalMs > 0)
            {
                while (Volatile.Read(ref inflight[i]) >= MaxInFlight && !stop.IsCancellationRequested)
                    Thread.Yield();
            }
            long t0 = Stopwatch.GetTimestamp();
            streams[i].Write(msg.Span[..MsgSize]);
            if (intervalMs == 0)
            {
                streams[i].Flush(true);
                Record(new[] { t0 }, Stopwatch.GetTimestamp());
            }
            else
            {
                pending[i].Enqueue(t0);
                Interlocked.Increment(ref inflight[i]);
            }
        }
    })).ToArray();

    Task? flusher = null;
    if (intervalMs > 0)
    {
        flusher = Task.Run(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                Thread.Sleep(intervalMs);
                var drained = new List<long>();
                for (int i = 0; i < Writers; i++)
                {
                    int c = 0;
                    while (pending[i].TryDequeue(out long t0)) { drained.Add(t0); c++; }
                    if (c > 0) Interlocked.Add(ref inflight[i], -c);
                }
                if (drained.Count == 0) continue;
                foreach (var s in streams) s.Flush(true);
                Record(drained, Stopwatch.GetTimestamp());
            }
        });
    }

    await Task.Delay(DurationMs);
    stop.Cancel();
    await Task.WhenAll(writerTasks);
    if (flusher is not null)
    {
        await flusher;
        var rest = new List<long>();
        for (int i = 0; i < Writers; i++)
            while (pending[i].TryDequeue(out long t0)) rest.Add(t0);
        if (rest.Count > 0)
        {
            foreach (var s in streams) s.Flush(true);
            Record(rest, Stopwatch.GetTimestamp());
        }
    }
    foreach (var s in streams) s.Dispose();

    double[] arr;
    lock (latLock) arr = lat.ToArray();
    Array.Sort(arr);
    double At(double q) => arr.Length == 0 ? 0 : arr[Math.Clamp((int)(q * (arr.Length - 1)), 0, arr.Length - 1)];
    return (arr.Length / (DurationMs / 1000.0), At(0.5), At(0.99), At(0.999));
}

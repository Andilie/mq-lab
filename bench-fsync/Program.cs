using System.Diagnostics;

const int MsgSize = 1024;
string dataDir = args.Length > 0 ? args[0] : "data";
Directory.CreateDirectory(dataDir);

Console.WriteLine($"target = {dataDir}, msg = {MsgSize}B, cores = {Environment.ProcessorCount}");
Console.WriteLine();
Console.WriteLine("  batch |  policy |    msg/s |   MB/s |  flush ms |    p50 |    p99");
Console.WriteLine("--------|---------|----------|--------|-----------|--------|-------");

int[] batches = { 32, 128, 512, 2048, 8192 };
const int Total = 200_000;

foreach (int batch in batches)
{
    foreach (bool sync in new[] { false, true })
    {
        var (msgPerSec, mbPerSec, p50, p99) = Run(batch, sync, Total);
        string policy = sync ? "fsync " : "nocp  ";
        Console.WriteLine($"{batch,7} | {policy} | {msgPerSec,8:F0} | {mbPerSec,6:F0} | {p50,9:F2} | {p50,6:F2} | {p99,6:F2}");
    }
}

Console.WriteLine();
Console.WriteLine("--- sequential read of last segment ---");
string seg = Path.Combine(dataDir, "segment.bin");
long fileLen = new FileInfo(seg).Length;
var sw = Stopwatch.StartNew();
using (var fs = new FileStream(seg, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 20, FileOptions.SequentialScan))
{
    Memory<byte> buf = new byte[1 << 20];
    long read = 0;
    int n;
    while ((n = fs.Read(buf.Span)) > 0) read += n;
    sw.Stop();
    Console.WriteLine($"read {read / 1024.0 / 1024.0:F0} MB in {sw.ElapsedMilliseconds} ms => {read / 1024.0 / 1024.0 / sw.Elapsed.TotalSeconds:F0} MB/s");
}

(double, double, double, double) Run(int batch, bool syncPerBatch, int total)
{
    string path = Path.Combine(dataDir, "segment.bin");
    if (File.Exists(path)) File.Delete(path);

    using var fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write,
        FileShare.None, 1 << 20, FileOptions.None);

    Memory<byte> msg = new byte[MsgSize];
    Random.Shared.NextBytes(msg.Span);

    int batchCount = total / batch;
    var lat = new double[batchCount];
    var totalSw = Stopwatch.StartNew();

    for (int b = 0; b < batchCount; b++)
    {
        var one = Stopwatch.StartNew();
        for (int i = 0; i < batch; i++) fs.Write(msg.Span);
        if (syncPerBatch) fs.Flush(true); else fs.Flush(false);
        one.Stop();
        lat[b] = one.Elapsed.TotalMilliseconds;
    }
    totalSw.Stop();
    fs.Flush(true);

    Array.Sort(lat);
    double At(double q) => lat[Math.Clamp((int)(q * (lat.Length - 1)), 0, lat.Length - 1)];

    double secs = totalSw.Elapsed.TotalSeconds;
    return (total / secs, total * (double)MsgSize / 1024 / 1024 / secs, At(0.5), At(0.99));
}

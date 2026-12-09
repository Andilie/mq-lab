using System.Buffers.Binary;
using System.Diagnostics;
using System.Text.Json;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;

int count = 100_000;
int payload = 1024;
int batch = 16;
string dataDir = "G:/bench-data/surgewavebench";
string outDir = "G:/mq-lab/surgewavebench-results";
bool keep = false;

for (int i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--count" when i + 1 < args.Length: count = int.Parse(args[++i]); break;
        case "--payload" when i + 1 < args.Length: payload = int.Parse(args[++i]); break;
        case "--batch" when i + 1 < args.Length: batch = int.Parse(args[++i]); break;
        case "--data" when i + 1 < args.Length: dataDir = args[++i]; break;
        case "--out" when i + 1 < args.Length: outDir = args[++i]; break;
        case "--keep": keep = true; break;
        default:
            Console.Error.WriteLine("可用：--count N --payload N --batch N --data DIR --out DIR");
            return 2;
    }
}

if (count % batch != 0)
{
    Console.Error.WriteLine("count 必须能被 batch 整除");
    return 2;
}

Directory.CreateDirectory(dataDir);
Directory.CreateDirectory(outDir);

// 用我们的 payload 构造 Kafka RecordBatch 头：61B header + batch × payload
const int HeaderSize = 61;
int batchLen = HeaderSize + batch * payload;
int batches = count / batch;
long expectedLogBytes = (long)batches * batchLen;

// ---- warmup：独立目录，不污染正式文件 ----
var warmDir = Path.Combine(dataDir, "warmup-" + Guid.NewGuid().ToString("N"));
Warmup(warmDir);

// ---- 正式测量 ----
var runDir = Path.Combine(dataDir, "run-" + Guid.NewGuid().ToString("N"));
Directory.CreateDirectory(runDir);
// 正常退出或异常退出都回收本次 run 目录；--keep 时才保留
AppDomain.CurrentDomain.ProcessExit += (_, _) =>
{
    if (!keep) { try { Directory.Delete(runDir, true); } catch { } }
};

var engine = new FileStorageEngine(runDir, baseOffset: 0, createNew: true,
                                   maxSize: Math.Max(1L << 30, expectedLogBytes * 2),
                                   bufferPool: null, useMmap: false);

Memory<byte> buf = new byte[batchLen];
var lat = new double[batches];

// 预热 JIT（正式 engine 写第一轮，不计时；先把 batch 0 写掉，后面从 batch 1 开始
// 会让 offset 对不上，所以这里只调用一次 FillHeader 做 JIT，不写正式文件）
FillBatch(buf.Span, 0, payload, batch);
GC.Collect();
GC.WaitForPendingFinalizers();
GC.Collect();

int g2 = GC.CollectionCount(2);
long alloc0 = GC.GetAllocatedBytesForCurrentThread();

for (int b = 0; b < batches; b++)
{
    FillBatch(buf.Span, (long)b * batch, payload, batch);
    long t0 = Stopwatch.GetTimestamp();
    engine.AppendAsync(buf.Span).GetAwaiter().GetResult();
    lat[b] = (Stopwatch.GetTimestamp() - t0) * 1e9 / Stopwatch.Frequency / batch;
}

long alloc1 = GC.GetAllocatedBytesForCurrentThread();
int gen2 = GC.CollectionCount(2) - g2;

engine.Dispose();

double totalNs = lat.Sum() * batch;
double avgNs = lat.Average();
double msgPerSec = 1e9 / avgNs;
double mbps = (double)count * payload / 1048576.0 / (totalNs / 1e9);

Array.Sort(lat);
double p50 = lat[(int)(0.50 * (lat.Length - 1))];
double p99 = lat[(int)(0.99 * (lat.Length - 1))];

bool ok = Verify(runDir, count, payload, batch, batchLen, batches);

var result = new
{
    engine = "Surgewave.FileStorageEngine 0.7.3",
    count, payload, batch, batches,
    msg_per_s = msgPerSec,
    MBps = mbps,
    p50_ns = p50,
    p99_ns = p99,
    alloc_B_per_op = (alloc1 - alloc0) / (double)count,
    gen2,
    log_bytes = new FileInfo(Path.Combine(runDir, "00000000000000000000.log")).Length,
    ok = ok ? 1 : 0,
    data_dir = runDir,
};

string json = JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true });
Console.WriteLine(json);
File.WriteAllText(Path.Combine(outDir, $"surgewave-b{batch}-{DateTime.Now:HHmmssfff}.json"), json);

if (!keep) { try { Directory.Delete(runDir, true); } catch { } }
return ok ? 0 : 1;

void Warmup(string dir)
{
    Directory.CreateDirectory(dir);
    var e = new FileStorageEngine(dir, 0, createNew: true,
                                  maxSize: Math.Max(1L << 30, expectedLogBytes * 2),
                                  bufferPool: null, useMmap: false);
    try
    {
        var w = new byte[batchLen];
        for (int b = 0; b < Math.Min(32, batches); b++)
        {
            FillBatch(w, (long)b * batch, payload, batch);
            e.AppendAsync(w).GetAwaiter().GetResult();
        }
        e.FlushAsync().AsTask().GetAwaiter().GetResult();
    }
    finally { e.Dispose(); }

    for (int attempt = 0; attempt < 5; attempt++)
    {
        try { Directory.Delete(dir, true); return; }
        catch
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Thread.Sleep(100 * (attempt + 1));
        }
    }
    Console.Error.WriteLine($"[cleanup] warmup 目录删除失败: {dir}");
}

static void FillBatch(Span<byte> dst, long baseOffset, int payload, int batch)
{
    int totalLen = dst.Length;
    dst.Clear();

    BinaryPrimitives.WriteInt64BigEndian(dst[0..], baseOffset);
    BinaryPrimitives.WriteInt32BigEndian(dst[8..], totalLen - 12);   // batchLength
    BinaryPrimitives.WriteInt32BigEndian(dst[12..], 0);               // partitionLeaderEpoch
    dst[16] = 2;                                                      // magic
    BinaryPrimitives.WriteUInt32BigEndian(dst[17..], 0);              // crc（引擎不校验）
    BinaryPrimitives.WriteInt16BigEndian(dst[21..], 0);               // attributes
    BinaryPrimitives.WriteInt32BigEndian(dst[23..], batch - 1);       // lastOffsetDelta
    long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    BinaryPrimitives.WriteInt64BigEndian(dst[27..], now);             // firstTimestamp
    BinaryPrimitives.WriteInt64BigEndian(dst[35..], now);             // maxTimestamp
    BinaryPrimitives.WriteInt64BigEndian(dst[43..], 0);               // producerId
    BinaryPrimitives.WriteInt16BigEndian(dst[51..], 0);               // producerEpoch
    BinaryPrimitives.WriteInt32BigEndian(dst[53..], 0);               // baseSequence
    BinaryPrimitives.WriteInt32BigEndian(dst[57..], batch);           // recordCount

    for (int k = 0; k < batch; k++)
    {
        var rec = dst.Slice(61 + k * payload, payload);
        rec.Fill(0xA5);
        BinaryPrimitives.WriteInt32LittleEndian(rec[^4..], (int)(baseOffset + k + 1));
    }
}

static bool Verify(string dir, int count, int payload, int batch, int batchLen, int batches)
{
    try
    {
        var logPath = Path.Combine(dir, "00000000000000000000.log");
        if (new FileInfo(logPath).Length != (long)batches * batchLen) return false;

        using var fs = File.OpenRead(logPath);
        byte[] head = new byte[61];
        byte[] tail = new byte[4];
        int step = Math.Max(1, batches / 50);
        for (int b = 0; b < batches; b += step)
        {
            fs.Position = (long)b * batchLen;
            fs.ReadExactly(head);
            if (BinaryPrimitives.ReadInt64BigEndian(head) != (long)b * batch) return false;
            if (BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(8)) != batchLen - 12) return false;
            if (BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(57)) != batch) return false;

            fs.Position = (long)b * batchLen + batchLen - 4;
            fs.ReadExactly(tail);
            if (BinaryPrimitives.ReadInt32LittleEndian(tail) != b * batch + batch) return false;
        }
        return true;
    }
    catch { return false; }
}

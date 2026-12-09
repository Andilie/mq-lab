using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Hashing;

/// <summary>
/// 我们现有 v1 段写入路径的基线：固定大小记录 + ArrayPool 风格连续缓冲 + RandomAccess.Write。
/// 与 FASTER Log 用同一条 payload，方便直接比较 msg/s。
/// </summary>
static class SegmentSuite
{
    public static Task<List<Case>> Run(BenchConfig cfg)
    {
        var res = new List<Case>();
        res.Add(WriteCase(cfg, "seg_randomaccess_write", FileOptions.None, false));
        // 归因用：与 seg_randomaccess_write 只差一件事，用来把 Surgewave 的差距拆开
        res.Add(WriteCase(cfg, "seg_randomaccess_noprealloc", FileOptions.None, false, preallocate: false));
        res.Add(WriteCase(cfg, "seg_randomaccess_async_handle", FileOptions.Asynchronous, false));
        res.Add(WriteCase(cfg, "seg_randomaccess_async_noprealloc", FileOptions.Asynchronous, false, preallocate: false));
        res.Add(WriteCase(cfg, "seg_writeThrough", FileOptions.WriteThrough, false));
        res.Add(WriteCase(cfg, "seg_write_plus_fsync", FileOptions.None, true));
        res.Add(BestPracticeCase(cfg));
        res.Add(ReadCase(cfg));
        return Task.FromResult(res);
    }

    /// <summary>
    /// 随机读一个批：一次 RandomAccess.Read 把整批读进池化缓冲。
    /// 这是 v1 的读路径形态（offset → filePos+length → pread → 零拷贝发出），
    /// 与 Surgewave 的 mmap / 池化两条读路径同口径（同样 4096 次、同样散列 offset）。
    /// </summary>
    static Case ReadCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("seg-read");
        var path = Path.Combine(dir, "seg.bin");
        try
        {
            int batchBytes = cfg.Batch * cfg.Payload;
            int batches = cfg.Count / cfg.Batch;

            Memory<byte> buf = new byte[batchBytes];
            using (var w = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.Read,
                                           FileOptions.None, preallocationSize: (long)cfg.Count * cfg.Payload))
            {
                for (int b = 0; b < batches; b++)
                {
                    for (int k = 0; k < cfg.Batch; k++)
                        Payload.Fill(buf.Span.Slice(k * cfg.Payload, cfg.Payload), b * cfg.Batch + k + 1);
                    RandomAccess.Write(w, buf.Span, (long)b * batchBytes);
                }
            }

            byte[] rented = ArrayPool<byte>.Shared.Rent(batchBytes);
            try
            {
                var dst = rented.AsMemory(0, batchBytes);
                using var h = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.None);
                int reads = Math.Min(batches, 4096);
                int bad = 0;

                var c = StoreCommon.MeasureBatched("segment", "seg_read_pooled_random", reads, 1, k =>
                {
                    int idx = (int)((long)k * 7919 % batches);
                    int n = RandomAccess.Read(h, dst.Span, (long)idx * batchBytes);
                    if (n != batchBytes || dst.Span[0] != Payload.Magic) bad++;
                });

                c.Metrics["MBps"] = batchBytes / 1048576.0 * c.Metrics["msg_per_s"];
                c.Metrics["reads"] = reads;
                c.Metrics["bad"] = bad;
                c.Metrics["ok"] = bad == 0 ? 1 : 0;
                return c;
            }
            finally { ArrayPool<byte>.Shared.Return(rented); }
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[segment] read: {e.GetType().Name}: {e.Message}");
            return Case.Error("segment", "seg_read_pooled_random");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case WriteCase(BenchConfig cfg, string name, FileOptions options, bool fsync, bool preallocate = true)
    {
        var dir = StoreCommon.NewDir("seg");
        var path = Path.Combine(dir, "seg.bin");
        try
        {
            int batchBytes = cfg.Batch * cfg.Payload;
            Memory<byte> buf = new byte[batchBytes];
            buf.Span.Fill(Payload.Magic);

            int batches = cfg.Count / cfg.Batch;
            long totalBytes = (long)cfg.Count * cfg.Payload;

            Case c;
            using (var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None,
                                                options, preallocationSize: preallocate ? totalBytes : 0))
            {
                c = StoreCommon.MeasureBatched("segment", name, batches, cfg.Batch, b =>
                {
                    for (int k = 0; k < cfg.Batch; k++)
                    {
                        var one = buf.Span.Slice(k * cfg.Payload, cfg.Payload);
                        BinaryPrimitives.WriteInt32LittleEndian(one[^4..], b * cfg.Batch + k + 1);
                    }
                    RandomAccess.Write(handle, buf.Span, (long)b * batchBytes);
                    if (fsync) RandomAccess.FlushToDisk(handle);
                });
            } // 必须先释放 FileShare.None 句柄，否则下面的校验读会被拒绝

            c.Metrics["MBps"] = totalBytes / 1048576.0 / (cfg.Count / (c.Metrics["msg_per_s"] <= 0 ? 1 : c.Metrics["msg_per_s"]));
            c.Metrics["ok"] = Payload.VerifyFile(path, cfg.Payload, cfg.Count) ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[segment] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("segment", name);
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    // ==================== v1 最佳实践：57B 头 + CRC32C + 稀疏索引 ====================

    const int HeaderSize = 57;
    const int IndexIntervalBytes = 4096;

    static Case BestPracticeCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("seg-bp");
        var logPath = Path.Combine(dir, "seg.log");
        var idxPath = Path.Combine(dir, "seg.index");
        try
        {
            int batchBytes = cfg.Batch * cfg.Payload;
            int batchLen = HeaderSize + batchBytes;
            int batches = cfg.Count / cfg.Batch;
            long logBytes = (long)batches * batchLen;
            int entriesPerBatch = Math.Max(1, IndexIntervalBytes / cfg.Payload);
            int indexEntriesPerBatch = (cfg.Batch + entriesPerBatch - 1) / entriesPerBatch;
            int indexEntries = indexEntriesPerBatch * batches;
            long indexBytes = (long)indexEntries * 8;

            byte[] logRented = ArrayPool<byte>.Shared.Rent(batchLen);
            byte[] idxRented = ArrayPool<byte>.Shared.Rent(indexEntriesPerBatch * 8);
            try
            {
                Memory<byte> logBuf = logRented.AsMemory(0, batchLen);
                Memory<byte> idxBuf = idxRented.AsMemory(0, indexEntriesPerBatch * 8);
                using var logHandle = File.OpenHandle(logPath, FileMode.Create, FileAccess.Write, FileShare.None,
                                                      FileOptions.None, preallocationSize: logBytes);
                using var idxHandle = File.OpenHandle(idxPath, FileMode.Create, FileAccess.Write, FileShare.None,
                                                      FileOptions.None, preallocationSize: indexBytes);
                var c = StoreCommon.MeasureBatched("segment", "seg_bestpractice_crc_index", batches, cfg.Batch, b =>
                {
                    long baseOffset = (long)b * cfg.Batch;
                    FillBatchHeader(logBuf.Span, baseOffset, cfg.Batch, cfg.Payload, batchLen);
                    for (int k = 0; k < cfg.Batch; k++)
                        Payload.Fill(logBuf.Span.Slice(HeaderSize + k * cfg.Payload, cfg.Payload),
                                     (int)(baseOffset + k + 1));

                    // 注：BCL 只提供 Crc32（IEEE，硬件加速），没有 Crc32C；
                    // 这里用它作为“硬件 CRC 成本”的代理，生产格式仍用 CRC32C。
                    uint crc = Crc32.HashToUInt32(logBuf.Span.Slice(16, batchLen - 16));
                    BinaryPrimitives.WriteUInt32LittleEndian(logBuf.Span[12..], crc);
                    RandomAccess.Write(logHandle, logBuf.Span, (long)b * batchLen);

                    int n = 0;
                    for (int k = 0; k < cfg.Batch; k += entriesPerBatch)
                    {
                        var e = idxBuf.Span.Slice(n * 8, 8);
                        BinaryPrimitives.WriteUInt32LittleEndian(e, (uint)(baseOffset + k));
                        BinaryPrimitives.WriteUInt32LittleEndian(e[4..],
                            (uint)((long)b * batchLen + HeaderSize + (long)k * cfg.Payload));
                        n++;
                    }
                    // 按批号算偏移，保证预热批被正式测量批覆盖，而不是追加成重复条目
                    long idxPos = (long)b * indexEntriesPerBatch * 8;
                    RandomAccess.Write(idxHandle, idxBuf.Span[..(n * 8)], idxPos);
                });

                c.Metrics["MBps"] = (double)cfg.Count * cfg.Payload / 1048576.0 /
                                    (cfg.Count / (c.Metrics["msg_per_s"] <= 0 ? 1 : c.Metrics["msg_per_s"]));
                c.Metrics["log_bytes"] = logBytes;
                c.Metrics["index_bytes"] = indexBytes;
                // 必须先释放 FileShare.None 句柄，校验读才能打开文件
                logHandle.Dispose();
                idxHandle.Dispose();
                c.Metrics["ok"] = VerifyBestPractice(logPath, idxPath, cfg, batchLen, batches, indexBytes) ? 1 : 0;
                return c;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(logRented);
                ArrayPool<byte>.Shared.Return(idxRented);
            }
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[segment] bestpractice: {e.GetType().Name}: {e.Message}");
            return Case.Error("segment", "seg_bestpractice_crc_index");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static void FillBatchHeader(Span<byte> h, long baseOffset, int records, int payload, int batchLen)
    {
        "SWRV"u8.CopyTo(h[..4]);
        BinaryPrimitives.WriteUInt16LittleEndian(h[4..], 1);
        BinaryPrimitives.WriteUInt16LittleEndian(h[6..], 0);
        BinaryPrimitives.WriteInt32LittleEndian(h[8..], batchLen);
        // h[12..16] = CRC32C，算完再回填
        BinaryPrimitives.WriteInt64LittleEndian(h[16..], baseOffset);
        BinaryPrimitives.WriteInt64LittleEndian(h[24..], DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        BinaryPrimitives.WriteInt32LittleEndian(h[32..], records);
        BinaryPrimitives.WriteInt32LittleEndian(h[36..], records * payload);
        h[40] = 0;
        BinaryPrimitives.WriteUInt16LittleEndian(h[41..], 0);
        BinaryPrimitives.WriteInt64LittleEndian(h[43..], 0);
        BinaryPrimitives.WriteInt32LittleEndian(h[51..], 0);
        BinaryPrimitives.WriteUInt16LittleEndian(h[55..], 0);
    }

    static bool VerifyBestPractice(string logPath, string idxPath, BenchConfig cfg,
                                   int batchLen, int batches, long indexBytes)
    {
        try
        {
            long logLen = new FileInfo(logPath).Length;
            long idxLen = new FileInfo(idxPath).Length;
            if (logLen != (long)batches * batchLen)
            {
                Console.Error.WriteLine($"[seg-bp] log len {logLen} != {(long)batches * batchLen}");
                return false;
            }
            if (idxLen != indexBytes)
            {
                Console.Error.WriteLine($"[seg-bp] index len {idxLen} != {indexBytes}");
                return false;
            }

            using var fs = File.OpenRead(logPath);
            int step = Math.Max(1, batches / 20);
            byte[] tmp = ArrayPool<byte>.Shared.Rent(batchLen);
            try
            {
                for (int b = 0; b < batches; b += step)
                {
                    fs.Position = (long)b * batchLen;
                    fs.ReadExactly(tmp.AsSpan(0, batchLen));
                    var h = tmp.AsSpan(0, batchLen);
                    if (!h[..4].SequenceEqual("SWRV"u8))
                    {
                        Console.Error.WriteLine($"[seg-bp] batch {b}: bad magic");
                        return false;
                    }
                    if (BinaryPrimitives.ReadInt32LittleEndian(h[8..]) != batchLen)
                    {
                        Console.Error.WriteLine($"[seg-bp] batch {b}: len {BinaryPrimitives.ReadInt32LittleEndian(h[8..])} != {batchLen}");
                        return false;
                    }
                    if (BinaryPrimitives.ReadInt64LittleEndian(h[16..]) != (long)b * cfg.Batch)
                    {
                        Console.Error.WriteLine($"[seg-bp] batch {b}: baseOffset {BinaryPrimitives.ReadInt64LittleEndian(h[16..])} != {b * cfg.Batch}");
                        return false;
                    }

                    uint stored = BinaryPrimitives.ReadUInt32LittleEndian(h[12..]);
                    uint actual = Crc32.HashToUInt32(h.Slice(16, batchLen - 16));
                    if (stored != actual)
                    {
                        Console.Error.WriteLine($"[seg-bp] batch {b}: crc {stored:X8} != {actual:X8}");
                        return false;
                    }

                    for (int k = 0; k < cfg.Batch; k += Math.Max(1, cfg.Batch / 4))
                    {
                        int at = HeaderSize + k * cfg.Payload + cfg.Payload - 4;
                        int seq = BinaryPrimitives.ReadInt32LittleEndian(h[at..]);
                        if (seq != b * cfg.Batch + k + 1)
                        {
                            Console.Error.WriteLine($"[seg-bp] batch {b} rec {k}: seq {seq} != {b * cfg.Batch + k + 1}");
                            return false;
                        }
                    }
                }
                return true;
            }
            finally { ArrayPool<byte>.Shared.Return(tmp); }
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[seg-bp] verify exception: {e.GetType().Name}: {e.Message}");
            return false;
        }
    }
}

static class Payload
{
    public const byte Magic = 0xA5;

    public static void Fill(Span<byte> dst, int seq)
    {
        dst.Fill(Magic);
        BinaryPrimitives.WriteInt32LittleEndian(dst[^4..], seq);
    }

    public static bool Check(ReadOnlySpan<byte> record, int seq) =>
        record.Length > 4 && record[0] == Magic && BinaryPrimitives.ReadInt32LittleEndian(record[^4..]) == seq;

    public static bool VerifyFile(string path, int size, int count)
    {
        try
        {
            using var fs = File.OpenRead(path);
            Memory<byte> tail = new byte[4];
            for (int i = 0; i < count; i += Math.Max(1, count / 200))
            {
                fs.Position = (long)i * size;
                if (fs.ReadByte() != Magic) return false;
                fs.Position = (long)(i + 1) * size - 4;
                fs.ReadExactly(tail.Span);
                if (BinaryPrimitives.ReadInt32LittleEndian(tail.Span) != i + 1) return false;
            }
            return true;
        }
        catch { return false; }
    }
}

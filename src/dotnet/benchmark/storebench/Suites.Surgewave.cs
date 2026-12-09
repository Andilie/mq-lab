using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;

/// <summary>
/// Surgewave 的 <c>FileStorageEngine</c>（Kafka 原生段引擎，Garnet 同族的现代化分支）作为第三个候选。
///
/// 与 segment / fasterlog 的口径对齐：同 count、同 payload、同 batch、同 G 盘、同一条 payload、
/// 计时窗口只包住"追加到页缓存"这一个动作（不 flush、不 fsync）。它与我们的段格式有一个
/// 不可消除的差异：引擎要求 Kafka v2 RecordBatch 头（61B，含 baseOffset/batchLength/maxTs/recordCount），
/// 我们的 v1 头是 57B——16KB 批上差 0.02%，可以忽略，但必须在报告里写明。
/// </summary>
static class SurgewaveSuite
{
    /// <summary>Kafka v2 RecordBatch 头，引擎在 Append 时解析 baseOffset(0) / batchLength(8) / maxTs(35) / recordCount(57)。</summary>
    const int HeaderSize = 61;

    public static Task<List<Case>> Run(BenchConfig cfg)
    {
        var res = new List<Case>
        {
            AppendCase(cfg, "sw_append_pagecache", flushPerBatch: false),
            AppendCase(cfg, "sw_append_flush_per_batch", flushPerBatch: true),
            RecoverCase(cfg),
        };
        res.AddRange(ReadCases(cfg));
        return Task.FromResult(res);
    }

    // ==================== 追加 ====================

    static Case AppendCase(BenchConfig cfg, string name, bool flushPerBatch)
    {
        var dir = StoreCommon.NewDir("sw-append");
        var jitDir = StoreCommon.NewDir("sw-jit");
        try
        {
            int batchLen = HeaderSize + cfg.Batch * cfg.Payload;
            int batches = cfg.Count / cfg.Batch;
            long records = (long)batches * cfg.Batch;
            long expected = (long)batches * batchLen;

            // 引擎是顺序追加（自己维护写位置），预热写会真实落盘并顶偏整个日志。
            // 所以 JIT 预热在独立目录、独立引擎上做，正式测量从空日志的第 0 批开始。
            JitWarmup(jitDir, batchLen, cfg, Math.Min(batches, 64));

            // maxSize 只影响 IsFull；引擎不会预分配，文件按写入增长（报告里单独标出这一点）
            var engine = new FileStorageEngine(dir, baseOffset: 0, createNew: true,
                                              maxSize: Math.Max(1L << 30, expected * 2),
                                              bufferPool: null, useMmap: false);
            Case c;
            long finalOffset;
            try
            {
                Memory<byte> buf = new byte[batchLen];
                c = StoreCommon.MeasureBatchedCold("surgewave", name, batches, cfg.Batch, b =>
                {
                    FillKafkaBatch(buf.Span, (long)b * cfg.Batch, cfg.Batch, cfg.Payload);
                    engine.AppendAsync(buf.Span).GetAwaiter().GetResult();
                    if (flushPerBatch) engine.FlushAsync().GetAwaiter().GetResult();
                });

                c.Metrics["MBps"] = (double)records * cfg.Payload / 1048576.0 /
                                    (records / (c.Metrics["msg_per_s"] <= 0 ? 1 : c.Metrics["msg_per_s"]));
                c.Metrics["log_bytes"] = expected;
                c.Metrics["index_bytes"] = new FileInfo(Path.Combine(dir, "00000000000000000000.index")).Length;
                finalOffset = engine.CurrentOffset;
            }
            finally { engine.Dispose(); }   // Dispose 内含真实 fsync，发生在计时窗口之外

            // 校验必须在句柄释放后做：引擎以 FileShare.Read 持有日志，进程内再开读句柄会被拒
            c.Metrics["current_offset"] = finalOffset;
            c.Metrics["ok"] = VerifyLog(dir, cfg, batchLen, batches) && finalOffset == records ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[surgewave] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("surgewave", name);
        }
        finally
        {
            StoreCommon.TryDeleteDir(dir);
            StoreCommon.TryDeleteDir(jitDir);
        }
    }

    static void JitWarmup(string dir, int batchLen, BenchConfig cfg, int batches)
    {
        var warm = new FileStorageEngine(dir, 0, createNew: true, maxSize: Math.Max(1L << 30, (long)batches * batchLen * 2),
                                         bufferPool: null, useMmap: false);
        try
        {
            var buf = new byte[batchLen];
            for (int b = 0; b < batches; b++)
            {
                FillKafkaBatch(buf, (long)b * cfg.Batch, cfg.Batch, cfg.Payload);
                warm.AppendAsync(buf).GetAwaiter().GetResult();
            }
            warm.FlushAsync().GetAwaiter().GetResult();
        }
        finally { warm.Dispose(); }
    }

    // ==================== 重开恢复 ====================

    static Case RecoverCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("sw-recover");
        try
        {
            int batchLen = HeaderSize + cfg.Batch * cfg.Payload;
            int batches = cfg.Count / cfg.Batch;
            long records = (long)batches * cfg.Batch;
            long expected = (long)batches * batchLen;
            long maxSize = Math.Max(1L << 30, expected * 2);

            var w = new FileStorageEngine(dir, 0, createNew: true, maxSize: maxSize, bufferPool: null, useMmap: false);
            Memory<byte> buf = new byte[batchLen];
            for (int b = 0; b < batches; b++)
            {
                FillKafkaBatch(buf.Span, (long)b * cfg.Batch, cfg.Batch, cfg.Payload);
                w.AppendAsync(buf.Span).GetAwaiter().GetResult();
            }
            w.FlushAsync().GetAwaiter().GetResult();
            w.Dispose();

            FileStorageEngine? reopened = null;
            var c = StoreCommon.Once("surgewave", "sw_reopen_recover",
                () => reopened = new FileStorageEngine(dir, 0, createNew: false, maxSize: maxSize, bufferPool: null, useMmap: false));
            c.Metrics["records"] = records;
            c.Metrics["ns_per_record"] = c.Metrics["p50_ns"] / records;
            c.Metrics["current_offset"] = reopened!.CurrentOffset;
            c.Metrics["size"] = reopened.Size;
            c.Metrics["ok"] = reopened.CurrentOffset == records && reopened.Size == expected ? 1 : 0;
            reopened.Dispose();
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[surgewave] recover: {e.GetType().Name}: {e.Message}");
            return Case.Error("surgewave", "sw_reopen_recover");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    // ==================== 读路径：mmap vs 池化缓冲 ====================

    static List<Case> ReadCases(BenchConfig cfg)
    {
        var res = new List<Case>();
        foreach (var (name, useMmap) in new[] { ("sw_read_mmap", true), ("sw_read_pooled", false) })
        {
            var dir = StoreCommon.NewDir("sw-read");
            try
            {
                int batchLen = HeaderSize + cfg.Batch * cfg.Payload;
                int batches = cfg.Count / cfg.Batch;
                long expected = (long)batches * batchLen;
                long maxSize = Math.Max(1L << 30, expected * 2);

                using (var w = new FileStorageEngine(dir, 0, createNew: true, maxSize: maxSize, bufferPool: null, useMmap: false))
                {
                    Memory<byte> buf = new byte[batchLen];
                    for (int b = 0; b < batches; b++)
                    {
                        FillKafkaBatch(buf.Span, (long)b * cfg.Batch, cfg.Batch, cfg.Payload);
                        w.AppendAsync(buf.Span).GetAwaiter().GetResult();
                    }
                    w.FlushAsync().GetAwaiter().GetResult();
                }

                using var r = new FileStorageEngine(dir, 0, createNew: false, maxSize: maxSize, bufferPool: null, useMmap: useMmap);
                int reads = Math.Min(batches, 4096);
                int bad = 0;

                var c = StoreCommon.MeasureBatched("surgewave", name, reads, 1, k =>
                {
                    int idx = (int)((long)k * 7919 % batches);          // 7919 质数，散开访问
                    var lease = r.ReadAsync((long)idx * cfg.Batch, batchLen).GetAwaiter().GetResult();
                    try
                    {
                        // 正文从 61B 头之后开始：首字节必须是 magic，末条记录的序号必须是 baseOffset+count
                        var span = lease.Data.Span;
                        if (lease.IsEmpty || lease.BatchCount != 1 || span.Length < batchLen) { bad++; return; }
                        if (span[HeaderSize] != Payload.Magic) { bad++; return; }
                        int seq = BinaryPrimitives.ReadInt32LittleEndian(span[(batchLen - 4)..]);
                        if (seq != idx * cfg.Batch + cfg.Batch) bad++;
                    }
                    finally { (lease as IDisposable)?.Dispose(); }
                });

                c.Metrics["MBps"] = batchLen / 1048576.0 * c.Metrics["msg_per_s"];
                c.Metrics["reads"] = reads;
                c.Metrics["bad"] = bad;
                c.Metrics["ok"] = bad == 0 ? 1 : 0;
                // BatchOffsets 每次都 new List<int>()，测一下它是否落在热路径上
                res.Add(c);
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"[surgewave] {name}: {e.GetType().Name}: {e.Message}");
                res.Add(Case.Error("surgewave", name));
            }
            finally { StoreCommon.TryDeleteDir(dir); }
        }
        return res;
    }

    // ==================== 帮助函数 ====================

    static void FillKafkaBatch(Span<byte> dst, long baseOffset, int batch, int payload)
    {
        int totalLen = HeaderSize + batch * payload;
        dst.Clear();

        BinaryPrimitives.WriteInt64BigEndian(dst, baseOffset);
        BinaryPrimitives.WriteInt32BigEndian(dst[8..], totalLen - 12);        // batchLength
        BinaryPrimitives.WriteInt32BigEndian(dst[12..], 0);                  // partitionLeaderEpoch
        dst[16] = 2;                                                          // magic
        BinaryPrimitives.WriteUInt32BigEndian(dst[17..], 0);                  // crc（引擎不校验）
        BinaryPrimitives.WriteInt16BigEndian(dst[21..], 0);                   // attributes
        BinaryPrimitives.WriteInt32BigEndian(dst[23..], batch - 1);           // lastOffsetDelta
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        BinaryPrimitives.WriteInt64BigEndian(dst[27..], now);                 // firstTimestamp
        BinaryPrimitives.WriteInt64BigEndian(dst[35..], now);                 // maxTimestamp
        BinaryPrimitives.WriteInt64BigEndian(dst[43..], 0);                   // producerId
        BinaryPrimitives.WriteInt16BigEndian(dst[51..], 0);                   // producerEpoch
        BinaryPrimitives.WriteInt32BigEndian(dst[53..], 0);                   // baseSequence
        BinaryPrimitives.WriteInt32BigEndian(dst[57..], batch);               // recordCount

        for (int k = 0; k < batch; k++)
            Payload.Fill(dst.Slice(HeaderSize + k * payload, payload), (int)(baseOffset + k + 1));
    }

    static bool VerifyLog(string dir, BenchConfig cfg, int batchLen, int batches)
    {
        try
        {
            var logPath = Path.Combine(dir, "00000000000000000000.log");
            if (new FileInfo(logPath).Length != (long)batches * batchLen)
            {
                Console.Error.WriteLine($"[surgewave] log len {new FileInfo(logPath).Length} != {(long)batches * batchLen}");
                return false;
            }

            using var fs = File.OpenRead(logPath);
            byte[] head = new byte[HeaderSize];
            Span<byte> tail = stackalloc byte[4];
            int step = Math.Max(1, batches / 20);
            for (int b = 0; b < batches; b += step)
            {
                fs.Position = (long)b * batchLen;
                fs.ReadExactly(head);
                if (BinaryPrimitives.ReadInt64BigEndian(head) != (long)b * cfg.Batch) return false;
                if (BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(8)) != batchLen - 12) return false;
                if (BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(57)) != cfg.Batch) return false;

                fs.Position = (long)b * batchLen + HeaderSize + (long)(cfg.Batch - 1) * cfg.Payload + cfg.Payload - 4;
                fs.ReadExactly(tail);
                if (BinaryPrimitives.ReadInt32LittleEndian(tail) != b * cfg.Batch + cfg.Batch) return false;
            }
            return true;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[surgewave] verify: {e.GetType().Name}: {e.Message}");
            return false;
        }
    }
}

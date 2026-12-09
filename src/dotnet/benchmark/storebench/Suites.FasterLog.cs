using System.Buffers.Binary;
using System.Diagnostics;
using FASTER.core;

/// <summary>
/// FASTER Log 作为“文件存储”候选：追加、提交频率、页大小、扫描回放与重开恢复。
/// 与 segment 基线使用同样的 payload 与条数。
/// </summary>
static class FasterLogSuite
{
    public static async Task<List<Case>> Run(BenchConfig cfg)
    {
        var res = new List<Case>();

        res.Add(EnqueueCase(cfg, "flog_enqueue_null_device", nullDevice: true, 20, 24, 26, 0));
        res.Add(EnqueueCase(cfg, "flog_enqueue_disk_page1m", false, 20, 24, 26, 0, LogChecksumType.PerEntry));
        // 与段文件基线的严格对等变体：关掉逐条 checksum，只比"追加到页缓存"这个动作
        res.Add(EnqueueCase(cfg, "flog_enqueue_disk_nochecksum", false, 20, 24, 26, 0, LogChecksumType.None));
        // FASTER Log 官方默认：4MB page / 8MB memory / 1GB segment
        res.Add(EnqueueCase(cfg, "flog_enqueue_default_pagesize", false, 22, 23, 30, 0, LogChecksumType.None));
        res.Add(EnqueueCase(cfg, "flog_enqueue_disk_page256k", false, 18, 22, 24, 0));
        res.Add(EnqueueCase(cfg, $"flog_enqueue_commit_every_{cfg.CommitEvery}", false, 20, 24, 26, cfg.CommitEvery));
        res.Add(BatchEnqueueCase(cfg));
        res.Add(MultiThreadCase(cfg, "flog_multi_thread_4", 4));
        res.Add(MultiThreadCase(cfg, "flog_multi_thread_8", 8));
        res.Add(MultiThreadCase(cfg, "flog_multi_thread_4_default_page", 4, 22, 23, 30));
        res.Add(AutoCommitCase(cfg));
        res.Add(await AsyncEnqueueCase(cfg));
        res.Add(CommitOnceCase(cfg));
        res.Add(ScanCase(cfg));
        res.Add(RecoveryCase(cfg));

        return res;
    }

    static FasterLog Open(string path, int pageBits, int memBits, int segBits, bool recover,
                          bool autoRefreshSafeTail = false, LogChecksumType checksum = LogChecksumType.PerEntry,
                          bool autoCommit = false, bool fastCommit = false)
    {
        var settings = new FasterLogSettings(path, deleteDirOnDispose: false)
        {
            PageSize = 1L << pageBits,
            MemorySize = 1L << memBits,
            SegmentSize = 1L << segBits,
            TryRecoverLatest = recover,
            LogChecksum = checksum,
            AutoRefreshSafeTailAddress = autoRefreshSafeTail,
            AutoCommit = autoCommit,
            FastCommitMode = fastCommit,
        };
        StoreCommon.Track(settings);
        return new FasterLog(settings);
    }

    /// <summary>官方示例推荐的批量 enqueue：一批必须装进同一页。</summary>
    readonly struct SpanBatch(ReadOnlyMemory<byte> buffer, int entrySize, int entries) : IReadOnlySpanBatch
    {
        public ReadOnlySpan<byte> Get(int index) => buffer.Span.Slice(index * entrySize, entrySize);
        public int TotalEntries() => entries;
    }

    static Case EnqueueCase(BenchConfig cfg, string name, bool nullDevice, int pageBits, int memBits, int segBits, int commitEvery,
                            LogChecksumType checksum = LogChecksumType.PerEntry)
    {
        var dir = StoreCommon.NewDir("flog-enq");
        try
        {
            using var log = nullDevice
                ? new FasterLog(new FasterLogSettings(null)
                {
                    PageSize = 1L << pageBits, MemorySize = 1L << memBits, SegmentSize = 1L << segBits,
                })
                : Open(dir, pageBits, memBits, segBits, false, checksum: checksum);

            Memory<byte> rec = new byte[cfg.Payload];
            Payload.Fill(rec.Span, 0);
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("fasterlog", name, batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(rec.Span[^4..], b * cfg.Batch + k + 1);
                    log.Enqueue(rec.Span);
                }
                if (commitEvery > 0 && (b + 1) * cfg.Batch % commitEvery == 0) log.Commit();
            }, ("MBps", (double)cfg.Count * cfg.Payload / 1048576.0 * 0));

            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["tail"] = log.TailAddress;
            c.Metrics["ok"] = log.TailAddress > 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", name);
        }
        finally { if (!nullDevice) StoreCommon.TryDeleteDir(dir); }
    }

    static Case BatchEnqueueCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-batch");
        try
        {
            using var log = Open(dir, 20, 24, 26, false, checksum: LogChecksumType.None);
            Memory<byte> buf = new byte[cfg.Batch * cfg.Payload];
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("fasterlog", "flog_batch16_nochecksum", batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                    Payload.Fill(buf.Span.Slice(k * cfg.Payload, cfg.Payload), b * cfg.Batch + k + 1);
                log.Enqueue(new SpanBatch(buf, cfg.Payload, cfg.Batch));
            });
            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["ok"] = log.TailAddress > 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] batch: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_batch16_nochecksum");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    /// <summary>官方示例风格：多个 writer 线程 + 独立 commit 线程（每 5ms 提交一次）。</summary>
    static Case MultiThreadCase(BenchConfig cfg, string name, int threads,
                                int pageBits = 20, int memBits = 24, int segBits = 26)
    {
        var dir = StoreCommon.NewDir("flog-mt");
        try
        {
            using var log = Open(dir, pageBits, memBits, segBits, false, checksum: LogChecksumType.None);
            using var cts = new CancellationTokenSource();
            var committer = Task.Run(() =>
            {
                while (!cts.IsCancellationRequested)
                {
                    Thread.Sleep(5);
                    log.Commit(true);
                }
            });

            long t0 = Stopwatch.GetTimestamp();
            Parallel.For(0, threads, new ParallelOptions { MaxDegreeOfParallelism = threads }, t =>
            {
                Memory<byte> rec = new byte[cfg.Payload];
                for (long i = t; i < cfg.Count; i += threads)
                {
                    Payload.Fill(rec.Span, (int)(i + 1));
                    while (!log.TryEnqueue(rec.Span, out _)) { }
                }
            });
            log.Commit(true);
            cts.Cancel();
            committer.GetAwaiter().GetResult();
            double ns = StoreCommon.Ns(t0);

            var c = Case.From("fasterlog", name, [ns / cfg.Count], 0, 0,
                ("msg_per_s", cfg.Count * 1e9 / ns),
                ("MBps", (double)cfg.Count * cfg.Payload / 1048576.0 * 1e9 / ns),
                ("threads", threads), ("tail", log.TailAddress), ("ok", log.TailAddress > 0 ? 1 : 0));
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", name);
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case AutoCommitCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-autocommit");
        try
        {
            using var log = Open(dir, 20, 24, 26, false, checksum: LogChecksumType.None, autoCommit: true);
            Memory<byte> rec = new byte[cfg.Payload];
            int batches = cfg.Count / cfg.Batch;
            var c = StoreCommon.MeasureBatched("fasterlog", "flog_autocommit_nochecksum", batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    Payload.Fill(rec.Span, b * cfg.Batch + k + 1);
                    log.Enqueue(rec.Span);
                }
            });
            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["ok"] = log.TailAddress > 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] autocommit: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_autocommit_nochecksum");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static async Task<Case> AsyncEnqueueCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-async");
        try
        {
            using var log = Open(dir, 20, 24, 26, false);
            Memory<byte> rec = new byte[cfg.Payload];
            Payload.Fill(rec.Span, 0);
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("fasterlog", "flog_enqueue_async_wait_commit", batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(rec.Span[^4..], b * cfg.Batch + k + 1);
                    log.EnqueueAsync(rec).AsTask().GetAwaiter().GetResult();
                }
                // 必须先主动触发 commit；只调 WaitForCommitAsync 会死等
                // （FASTER 只在页边界自动提交，小数据量永远到不了）。
                log.Commit(spinWait: true);
            });

            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["ok"] = log.CommittedUntilAddress >= log.TailAddress ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] async: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_enqueue_async_wait_commit");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case CommitOnceCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-commit");
        try
        {
            using var log = Open(dir, 20, 24, 26, false);
            Memory<byte> rec = new byte[cfg.Payload];
            for (int i = 0; i < cfg.Count; i++)
            {
                Payload.Fill(rec.Span, i + 1);
                log.Enqueue(rec.Span);
            }
            long tail = log.TailAddress;
            var c = StoreCommon.Once("fasterlog", "flog_commit_once", () => log.Commit(spinWait: true));
            c.Metrics["records"] = cfg.Count;
            c.Metrics["commit_ns_per_record"] = c.Metrics["p50_ns"] / cfg.Count;
            c.Metrics["ok"] = log.CommittedUntilAddress >= tail ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] commit: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_commit_once");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case ScanCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-scan");
        try
        {
            using (var log = Open(dir, 20, 24, 26, false))
            {
                Memory<byte> rec = new byte[cfg.Payload];
                for (int i = 0; i < cfg.Count; i++)
                {
                    Payload.Fill(rec.Span, i + 1);
                    log.Enqueue(rec.Span);
                }
                log.Commit(spinWait: true);
            }

            Console.Error.WriteLine("    -> fasterlog/flog_scan_replay");
            using var log2 = Open(dir, 20, 24, 26, true, autoRefreshSafeTail: true);
            long end = log2.TailAddress;   // 恢复到 tail，scanUncommitted=true 保证全部可见
            long t0 = Stopwatch.GetTimestamp();
            int n = 0;
            bool good = true;
            using (var iter = log2.Scan(log2.BeginAddress, end, scanUncommitted: true))
            {
                int spins = 0;
                while (true)
                {
                    if (iter.GetNext(out byte[] entry, out int len, out _, out _))
                    {
                        n++;
                        if (!Payload.Check(entry.AsSpan(0, len), n)) { good = false; break; }
                        spins = 0;
                    }
                    else if (iter.Ended || ++spins > 1000) break;
                    else iter.WaitAsync().AsTask().GetAwaiter().GetResult();
                }
            }
            double ns = StoreCommon.Ns(t0);
            var c = Case.From("fasterlog", "flog_scan_replay", [ns], 0, 0,
                ("records", n), ("begin", log2.BeginAddress), ("end", end),
                ("msg_per_s", n * 1e9 / ns),
                ("MBps", (double)n * cfg.Payload / 1048576.0 * 1e9 / ns), ("ok", good && n == cfg.Count ? 1 : 0));
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] scan: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_scan_replay");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case RecoveryCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("flog-recover");
        try
        {
            using (var log = Open(dir, 20, 24, 26, false))
            {
                Memory<byte> rec = new byte[cfg.Payload];
                for (int i = 0; i < cfg.Count; i++)
                {
                    Payload.Fill(rec.Span, i + 1);
                    log.Enqueue(rec.Span);
                }
                log.Commit(spinWait: true);
            }

            var c = StoreCommon.Once("fasterlog", "flog_reopen_recover", () =>
            {
                using var reopened = Open(dir, 20, 24, 26, true);
                if (reopened.CommittedUntilAddress <= 0) throw new InvalidOperationException("恢复后没有 commit 位点");
            });
            c.Metrics["records"] = cfg.Count;
            c.Metrics["ok"] = 1;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterlog] recovery: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterlog", "flog_reopen_recover");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }
}

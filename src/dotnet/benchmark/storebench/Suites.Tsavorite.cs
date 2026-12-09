using System.Buffers.Binary;
using System.Diagnostics;
using Tsavorite.core;

/// <summary>
/// TsavoriteLog（Garnet 的 AOF 底座，FASTER Log 的活跃分支）作为第四方候选。
///
/// 用例与 <see cref="FasterLogSuite"/> 一一对应，方便直接对着看：同样的 payload、同样的
/// page/memory/segment 档位、同样的 commit 语义。差别只在两处：
/// ① 它多了逐条 header（Garnet AOF 的 <c>AofHeader</c> 就是这么用的）；
/// ② 它有 <c>CommitStrongly</c>，会返回 commitTail 与本次提交条数。
///
/// 获取方式：`Tsavorite.core.dll` **随 `Microsoft.Garnet` NuGet 一起发布**，
/// 不需要 vendor 源码（`docs/tsavorite-log.md` 里"没有 NuGet"的说法已修正）。
/// </summary>
static class TsavoriteSuite
{
    public static Task<List<Case>> Run(BenchConfig cfg)
    {
        // 只保留回答"能不能用"所必需的几项；其余变体（page1m/256k、batch、header、autocommit-nofast、
        // scan_replay、commit_once）在 storebench-results-tsl-b16/ 与 -tsl-vs-flog-r2/ 里已有数据。
        var res = new List<Case>
        {
            // ① Garnet AOF 的官方配置（GarnetServerOptions.GetAofSettings）：
            //    AofPageSize=32m / AofMemorySize=128m / AofSegmentSize=1g / FastCommitMode=true
            //    AutoCommit=AofAutoCommit(= CommitFrequencyMs==0 → true) / MutableFraction=0.9 / TryRecoverLatest=false
            EnqueueCase(cfg, "tsl_garnet_aof_default", 25, 27, 30, 0, LogChecksumType.None,
                        autoCommit: true, fastCommit: true, mutableFraction: 0.9),
            // ② 同尺寸、只按 --commit-every 手动提交：把"尺寸"与"提交模式"两个变量拆开
            EnqueueCase(cfg, "tsl_garnet_aof_manual_commit", 25, 27, 30, cfg.CommitEvery, LogChecksumType.None,
                        autoCommit: false, fastCommit: true, mutableFraction: 0.9),
            // ③ TsavoriteLogSettings 自身默认（4m 页 / 8m 内存 / 1g 段），与 FASTER 默认档位相同，便于对齐
            EnqueueCase(cfg, "tsl_enqueue_default_pagesize", 22, 23, 30, 0, LogChecksumType.None),
            RecoveryCase(cfg),
        };
        return Task.FromResult(res);
    }

    static TsavoriteLog Open(string path, int pageBits, int memBits, int segBits, bool recover,
                             LogChecksumType checksum = LogChecksumType.PerEntry, bool autoCommit = false,
                             bool fastCommit = false, double? mutableFraction = null)
    {
        var settings = new TsavoriteLogSettings(path, deleteDirOnDispose: false)
        {
            PageSizeBits = pageBits,
            MemorySizeBits = memBits,
            SegmentSizeBits = segBits,
            TryRecoverLatest = recover,
            LogChecksum = checksum,
            AutoCommit = autoCommit,
            FastCommitMode = fastCommit,
        };
        if (mutableFraction is { } mf) settings.MutableFraction = mf;
        StoreCommon.Track(settings);
        return new TsavoriteLog(settings);
    }

    readonly struct SpanBatch(ReadOnlyMemory<byte> buffer, int entrySize, int entries) : IReadOnlySpanBatch
    {
        public ReadOnlySpan<byte> Get(int index) => buffer.Span.Slice(index * entrySize, entrySize);
        public int TotalEntries() => entries;
    }

    /// <summary>逐条 Enqueue，与 FASTER 的 flog_enqueue_* 严格对应。</summary>
    static Case EnqueueCase(BenchConfig cfg, string name, int pageBits, int memBits, int segBits,
                            int commitEvery, LogChecksumType checksum, bool autoCommit = false,
                            bool fastCommit = false, double? mutableFraction = null)
    {
        var dir = StoreCommon.NewDir("tsl-enq");
        try
        {
            using var log = Open(dir, pageBits, memBits, segBits, false, checksum, autoCommit, fastCommit, mutableFraction);
            Memory<byte> rec = new byte[cfg.Payload];
            Payload.Fill(rec.Span, 0);
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("tsavorite", name, batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(rec.Span[^4..], b * cfg.Batch + k + 1);
                    log.Enqueue(rec.Span);
                }
                if (commitEvery > 0 && (b + 1) * cfg.Batch % commitEvery == 0) log.Commit();
            });

            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["tail"] = log.TailAddress;
            c.Metrics["ok"] = log.TailAddress > 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[tsavorite] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", name);
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case BatchEnqueueCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("tsl-batch");
        try
        {
            using var log = Open(dir, 20, 24, 26, false, LogChecksumType.None);
            Memory<byte> buf = new byte[cfg.Batch * cfg.Payload];
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("tsavorite", "tsl_batch_nochecksum", batches, cfg.Batch, b =>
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
            Console.Error.WriteLine($"[tsavorite] batch: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", "tsl_batch_nochecksum");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    /// <summary>
    /// 逐条 header：Garnet AOF 用它记录 <c>AofHeader</c>（版本/长度/校验）。
    /// 这是 FASTER Log 没有的能力——它把"记录头"留给上层自己塞进 payload。
    /// </summary>
    static Case HeaderCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("tsl-header");
        try
        {
            using var log = Open(dir, 20, 24, 26, false, LogChecksumType.None);
            Memory<byte> rec = new byte[cfg.Payload];
            Payload.Fill(rec.Span, 0);
            int batches = cfg.Count / cfg.Batch;

            var c = StoreCommon.MeasureBatched("tsavorite", "tsl_enqueue_with_header", batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(rec.Span[^4..], b * cfg.Batch + k + 1);
                    log.Enqueue((long)(b * cfg.Batch + k + 1), rec.Span, out _);
                }
            });
            c.Metrics["MBps"] = cfg.Payload * c.Metrics["msg_per_s"] / 1048576.0;
            c.Metrics["ok"] = log.TailAddress > 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[tsavorite] header: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", "tsl_enqueue_with_header");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case CommitOnceCase(BenchConfig cfg, string name, bool strong)
    {
        var dir = StoreCommon.NewDir("tsl-commit");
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
            long commitTail = 0, commitNum = 0;

            var c = StoreCommon.Once("tsavorite", name, () =>
            {
                if (strong) log.CommitStrongly(out commitTail, out commitNum, spinWait: true);
                else log.Commit(spinWait: true);
            });
            c.Metrics["records"] = cfg.Count;
            c.Metrics["commit_ns_per_record"] = c.Metrics["p50_ns"] / cfg.Count;
            if (strong)
            {
                c.Metrics["commit_tail"] = commitTail;
                c.Metrics["commit_num"] = commitNum;
            }
            c.Metrics["ok"] = log.CommittedUntilAddress >= tail ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[tsavorite] commit: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", name);
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case ScanCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("tsl-scan");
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

            Console.Error.WriteLine("    -> tsavorite/tsl_scan_replay");
            using var log2 = Open(dir, 20, 24, 26, true);
            long end = log2.TailAddress;
            long t0 = Stopwatch.GetTimestamp();
            int n = 0;
            bool good = true;
            using (var iter = log2.Scan(log2.BeginAddress, end, scanUncommitted: true))
            {
                int spins = 0;
                while (true)
                {
                    if (iter.GetNext(out byte[] entry, out int len, out _))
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
            return Case.From("tsavorite", "tsl_scan_replay", [ns], 0, 0,
                ("records", n), ("begin", log2.BeginAddress), ("end", end),
                ("msg_per_s", n * 1e9 / ns),
                ("MBps", (double)n * cfg.Payload / 1048576.0 * 1e9 / ns),
                ("ok", good && n == cfg.Count ? 1 : 0));
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[tsavorite] scan: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", "tsl_scan_replay");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case RecoveryCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("tsl-recover");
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

            var c = StoreCommon.Once("tsavorite", "tsl_reopen_recover", () =>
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
            Console.Error.WriteLine($"[tsavorite] recovery: {e.GetType().Name}: {e.Message}");
            return Case.Error("tsavorite", "tsl_reopen_recover");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }
}

using System.Diagnostics;
using FASTER.core;

/// <summary>
/// FasterKV 作为“位点 / 索引类文件存储”候选：内存与落盘写入、checkpoint、evict 后读、恢复。
/// key/value 均为 long，避免序列化成本掩盖存储引擎本身的差异。
/// </summary>
static class FasterKvSuite
{
    public static async Task<List<Case>> Run(BenchConfig cfg)
    {
        var res = new List<Case>();
        res.Add(UpsertCase(cfg, "fkv_mem_upsert", nullDevice: true));
        res.Add(ReadCase(cfg, "fkv_mem_read", nullDevice: true));
        res.Add(UpsertCase(cfg, "fkv_disk_upsert", nullDevice: false));
        res.Add(CheckpointCase(cfg));
        res.Add(await EvictReadCase(cfg));
        res.Add(await RecoverCase(cfg));
        return res;
    }

    static FasterKV<long, long> Open(string? path, bool recover)
    {
        var settings = path is null
            ? new FasterKVSettings<long, long>(null)
            : new FasterKVSettings<long, long>(path) { TryRecoverLatest = recover };
        StoreCommon.Track(settings);
        return new FasterKV<long, long>(settings);
    }

    static ClientSession<long, long, long, long, Empty, IFunctions<long, long, long, long, Empty>> NewSession(FasterKV<long, long> store)
        => store.NewSession(new SimpleFunctions<long, long>());

    static Case UpsertCase(BenchConfig cfg, string name, bool nullDevice)
    {
        var dir = nullDevice ? "" : StoreCommon.NewDir("fkv-upsert");
        try
        {
            using var store = Open(nullDevice ? null : dir, false);
            using var session = NewSession(store);

            int batches = cfg.Count / cfg.Batch;
            var c = StoreCommon.MeasureBatched("fasterkv", name, batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    long key = b * cfg.Batch + k;
                    long value = key * 3 + 1;
                    session.Upsert(ref key, ref value);
                }
            });
            c.Metrics["ops_per_s"] = c.Metrics["msg_per_s"];
            c.Metrics["ok"] = 1;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterkv] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterkv", name);
        }
        finally { if (!nullDevice) StoreCommon.TryDeleteDir(dir); }
    }

    static Case ReadCase(BenchConfig cfg, string name, bool nullDevice)
    {
        var dir = nullDevice ? "" : StoreCommon.NewDir("fkv-read");
        try
        {
            using var store = Open(nullDevice ? null : dir, false);
            using var session = NewSession(store);
            for (long i = 0; i < cfg.Count; i++)
            {
                long v = i * 3 + 1;
                session.Upsert(ref i, ref v);
            }

            int bad = 0;
            int batches = cfg.Count / cfg.Batch;
            var c = StoreCommon.MeasureBatched("fasterkv", name, batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    long key = b * cfg.Batch + k;
                    long output = 0;
                    var st = session.Read(ref key, ref output);
                    if (!st.Found || output != key * 3 + 1) bad++;
                }
            }, () => bad = 0);
            c.Metrics["ops_per_s"] = c.Metrics["msg_per_s"];
            c.Metrics["ok"] = bad == 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterkv] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterkv", name);
        }
        finally { if (!nullDevice) StoreCommon.TryDeleteDir(dir); }
    }

    static Case CheckpointCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("fkv-ckpt");
        try
        {
            using var store = Open(dir, false);
            using var session = NewSession(store);
            for (long i = 0; i < cfg.Count; i++)
            {
                long v = i * 3 + 1;
                session.Upsert(ref i, ref v);
            }

            var c = StoreCommon.Once("fasterkv", "fkv_disk_checkpoint", () =>
                store.TakeFullCheckpointAsync(CheckpointType.FoldOver).AsTask().GetAwaiter().GetResult());
            c.Metrics["records"] = cfg.Count;
            c.Metrics["ns_per_record"] = c.Metrics["p50_ns"] / cfg.Count;
            c.Metrics["ok"] = Directory.EnumerateFileSystemEntries(dir).Any() ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterkv] checkpoint: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterkv", "fkv_disk_checkpoint");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static async Task<Case> EvictReadCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("fkv-evict");
        try
        {
            using (var store = Open(dir, false))
            {
                using var session = NewSession(store);
                for (long i = 0; i < cfg.Count; i++)
                {
                    long v = i * 3 + 1;
                    session.Upsert(ref i, ref v);
                }
                await store.TakeFullCheckpointAsync(CheckpointType.FoldOver);
                store.Log.FlushAndEvict(true);
            }

            using var store2 = Open(dir, true);
            // 恢复会把记录重新载入内存；必须再 evict 一次，否则 pending=0，测的不是磁盘读
            store2.Log.FlushAndEvict(true);
            using var session2 = NewSession(store2);
            int bad = 0, pending = 0;
            int batches = cfg.Count / cfg.Batch;
            var c = StoreCommon.MeasureBatched("fasterkv", "fkv_read_after_evict", batches, cfg.Batch, b =>
            {
                for (int k = 0; k < cfg.Batch; k++)
                {
                    long key = b * cfg.Batch + k;
                    long output = 0;
                    var st = session2.Read(ref key, ref output);
                    if (st.IsPending)
                    {
                        Interlocked.Increment(ref pending);
                        session2.CompletePendingWithOutputs(out var it, true);
                        while (it.Next())
                        {
                            long got = it.Current.Output;
                            long want = it.Current.Key * 3 + 1;
                            if (!it.Current.Status.Found || got != want) Interlocked.Increment(ref bad);
                        }
                        it.Dispose();
                    }
                    else if (!st.Found || output != key * 3 + 1) Interlocked.Increment(ref bad);
                }
            }, () => { bad = 0; pending = 0; });
            c.Metrics["ops_per_s"] = c.Metrics["msg_per_s"];
            c.Metrics["pending"] = pending;
            c.Metrics["ok"] = bad == 0 ? 1 : 0;
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterkv] evict read: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterkv", "fkv_read_after_evict");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static async Task<Case> RecoverCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("fkv-recover");
        try
        {
            using (var store = Open(dir, false))
            {
                using var writerSession = NewSession(store);
                for (long i = 0; i < cfg.Count; i++)
                {
                    long v = i * 3 + 1;
                    writerSession.Upsert(ref i, ref v);
                }
                await store.TakeFullCheckpointAsync(CheckpointType.FoldOver);
            }

            FasterKV<long, long>? opened = null;
            ClientSession<long, long, long, long, Empty, IFunctions<long, long, long, long, Empty>>? session = null;
            var c = StoreCommon.Once("fasterkv", "fkv_reopen_recover", () =>
            {
                opened = Open(dir, true);
                if (opened.RecoveredVersion <= 1) throw new InvalidOperationException("未恢复到 checkpoint");
                session = NewSession(opened);
            });
            int bad = 0;
            for (long i = 0; i < cfg.Count; i += Math.Max(1, cfg.Count / 500))
            {
                long output = 0;
                var st = session!.Read(ref i, ref output);
                if (!st.Found || output != i * 3 + 1) bad++;
            }
            c.Metrics["records"] = cfg.Count;
            c.Metrics["ok"] = bad == 0 ? 1 : 0;
            session?.Dispose();
            opened?.Dispose();
            return c;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[fasterkv] recover: {e.GetType().Name}: {e.Message}");
            return Case.Error("fasterkv", "fkv_reopen_recover");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }
}

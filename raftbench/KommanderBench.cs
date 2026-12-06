using System.Diagnostics;
using System.Net;
using Kommander;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Kommander 1.16.2 三节点、单分区（partition 1）的提交延迟。
/// 同进程起 3 个 Kestrel(gRPC/h2c) + RocksDB WAL，syncWrites=false（页缓存级持久性）。
/// </summary>
static class KommanderBench
{
    public static async Task RunAsync(int frame, int iters = 300, int warmup = 10)
    {
        const int NodeCount = 3;
        const int Partition = 1;          // partition 0 保留给内部

        var lf = LoggerFactory.Create(b => b.SetMinimumLevel(LogLevel.Error));
        var apps = new List<WebApplication>();
        var rafts = new List<IRaft>();

        try
        {
            for (int i = 1; i <= NodeCount; i++)
            {
                int port = 8100 + i;
                var cfg = new RaftConfiguration
                {
                    NodeName = $"node-{i}",
                    NodeId = i,
                    Host = "127.0.0.1",
                    Port = port,
                    InitialPartitions = 4,
                    GrpcScheme = "http://",
                };

                var peers = Enumerable.Range(1, NodeCount).Where(x => x != i)
                                      .Select(x => new RaftNode($"127.0.0.1:{8100 + x}"))
                                      .ToList();

                var raft = new RaftManager(
                    cfg,
                    new StaticDiscovery(peers),
                    new RocksDbWAL(path: $"./data/node{i}", revision: $"node-{i}",
                                   logger: lf.CreateLogger<IRaft>(), syncWrites: false),
                    new GrpcCommunication(),
                    new HybridLogicalClock(),
                    lf.CreateLogger<IRaft>());

                raft.OnReplicationReceived += (_, _) => Task.FromResult(true);
                raft.OnLogRestored += (_, _) => Task.FromResult(true);

                var builder = WebApplication.CreateBuilder();
                builder.Logging.SetMinimumLevel(LogLevel.Error);
                builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, port,
                                                               l => l.Protocols = HttpProtocols.Http2));
                builder.Services.AddSingleton<IRaft>(raft);
                builder.Services.AddKommanderGrpc();

                var app = builder.Build();
                app.MapGrpcRaftRoutes();
                await app.StartAsync();

                apps.Add(app);
                rafts.Add(raft);
            }

            await Task.WhenAll(rafts.Select(r => r.JoinCluster(CancellationToken.None)));

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            string leaderEp = await rafts[0].WaitForLeader(Partition, cts.Token);
            var leader = rafts.First(r => r.GetLocalEndpoint() == leaderEp);

            var payload = new byte[frame];
            Random.Shared.NextBytes(payload);

            for (int i = 0; i < warmup; i++)
            {
                var r0 = await leader.ReplicateLogs(Partition, "bench", payload, true,
                                                    leader.GetPartitionGeneration(Partition),
                                                    leader.GetPartitionTerm(Partition),
                                                    CancellationToken.None);
                if (!r0.Success) { Console.WriteLine($"warmup failed: {r0.Status}"); return; }
            }

            var lat = new double[iters];
            var sw = Stopwatch.StartNew();
            for (int i = 0; i < iters; i++)
            {
                var gen = leader.GetPartitionGeneration(Partition);
                var term = leader.GetPartitionTerm(Partition);

                long t = Stopwatch.GetTimestamp();
                var r = await leader.ReplicateLogs(Partition, "bench", payload, true, gen, term,
                                                   CancellationToken.None);
                lat[i] = (Stopwatch.GetTimestamp() - t) * 1e9 / Stopwatch.Frequency;

                if (!r.Success) throw new Exception($"replicate failed: {r.Status}");
            }
            sw.Stop();

            Report.Print("Kommander (gRPC+protobuf, RocksDB)", frame, iters, lat, sw);
        }
        finally
        {
            foreach (var a in apps)
            {
                try { await a.StopAsync(); await a.DisposeAsync(); } catch { }
            }
        }
    }
}

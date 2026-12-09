using System.Text.Json;

int rounds = 3;
int warmup = 1;
int count = 100_000;
int payload = 1024;
int batch = 16;
int commitEvery = 1000;
string? outDir = null;   // 不传 --out 时自动落 results/<runId>
string suitesArg = "all";
string dataDir = StoreCommon.DataDir;

for (int i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--rounds" when i + 1 < args.Length: rounds = int.Parse(args[++i]); break;
        case "--warmup" when i + 1 < args.Length: warmup = int.Parse(args[++i]); break;
        case "--count" when i + 1 < args.Length: count = int.Parse(args[++i]); break;
        case "--payload" when i + 1 < args.Length: payload = int.Parse(args[++i]); break;
        case "--batch" when i + 1 < args.Length: batch = int.Parse(args[++i]); break;
        case "--commit-every" when i + 1 < args.Length: commitEvery = int.Parse(args[++i]); break;
        case "--out" when i + 1 < args.Length: outDir = args[++i]; break;
        case "--data" when i + 1 < args.Length: dataDir = args[++i]; break;
        case "--suites" when i + 1 < args.Length: suitesArg = args[++i]; break;
        default:
            Console.Error.WriteLine($"未知参数 {args[i]}");
            Console.Error.WriteLine("可用：--rounds N --warmup N --count N --payload N --batch N --commit-every N --out DIR --data DIR --suites LIST");
            return 2;
    }
}

// count 必须能被 batch 整除：否则 `count / batch` 会静默丢掉尾部的 count % batch 条，
// 各引擎都按截断后的条数跑，报告里的 count 就成了假数。
if (batch <= 0 || count % batch != 0)
{
    Console.Error.WriteLine($"count({count}) 必须能被 batch({batch}) 整除");
    return 2;
}

StoreCommon.UseDataDir(dataDir);// 正常退出/未处理异常都兜底回收本进程创建的临时目录
AppDomain.CurrentDomain.ProcessExit += (_, _) => StoreCommon.CleanupAll();
var cfg = new BenchConfig(count, payload, batch, commitEvery);

string[] known = ["segment", "fasterlog", "tsavorite", "fasterkv", "surgewave", "zlog"];
var want = suitesArg.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .Select(s => s.ToLowerInvariant())
                    .ToHashSet();
foreach (var s in want)
{
    if (s != "all" && !known.Contains(s))
    {
        Console.Error.WriteLine($"未知套件 {s}；可用：all,{string.Join(",", known)}");
        return 2;
    }
}

bool On(string s) => want.Contains("all") || want.Contains(s);
var selected = known.Where(On).ToArray();

// 溯源在开跑前确定：runId 同时作为默认输出目录名
var config = new Dictionary<string, string>
{
    ["rounds"] = rounds.ToString(), ["warmup"] = warmup.ToString(),
    ["count"] = count.ToString(), ["payload"] = payload.ToString(),
    ["batch"] = batch.ToString(), ["commit_every"] = commitEvery.ToString(),
    ["suites"] = string.Join(",", selected), ["data"] = StoreCommon.DataDir,
};
var seed = Provenance.Create("storebench", args, config);
outDir ??= Path.Combine(Provenance.RepoRoot(), "results", seed.RunId);
var prov = seed.WithOut(outDir);
Console.Error.WriteLine($"run : {prov.RunId}   git: {prov.GitSha[..Math.Min(7, prov.GitSha.Length)]}{(prov.Dirty ? " (dirty)" : "")}");
Console.Error.WriteLine($"out : {outDir}");
Console.Error.WriteLine($"套件: {string.Join(", ", selected)}   count={count} payload={payload} batch={batch}");
Console.Error.WriteLine($"data: {StoreCommon.DataDir}");

var all = new List<Case>();
for (int r = -warmup; r < rounds; r++)
{
    bool isWarm = r < 0;
    var bag = isWarm ? new List<Case>() : all;
    Console.Error.WriteLine(isWarm ? $"== warmup {-r}/{warmup} ==" : $"== round {r + 1}/{rounds} ==");

    if (On("segment")) bag.AddRange(await Safe("segment", () => SegmentSuite.Run(cfg)));
    if (On("fasterlog")) bag.AddRange(await Safe("fasterlog", () => FasterLogSuite.Run(cfg)));
    if (On("tsavorite")) bag.AddRange(await Safe("tsavorite", () => TsavoriteSuite.Run(cfg)));
    if (On("fasterkv")) bag.AddRange(await Safe("fasterkv", () => FasterKvSuite.Run(cfg)));
    if (On("surgewave")) bag.AddRange(await Safe("surgewave", () => SurgewaveSuite.Run(cfg)));
    if (On("zlog")) bag.AddRange(await Safe("zlog", () => ZLogSuite.Run(cfg)));
}

// 跨轮次中位数 + 跨轮 min/max
var agg = new List<Case>();
foreach (var g in all.GroupBy(c => (c.Suite, c.Name)))
{
    var keys = g.SelectMany(x => x.Metrics.Keys).Distinct().ToArray();
    var m = new Dictionary<string, double>();
    foreach (var k in keys)
    {
        var vals = g.Select(x => x.Metrics.TryGetValue(k, out var v) ? v : double.NaN)
                    .Where(v => !double.IsNaN(v)).OrderBy(v => v).ToArray();
        if (vals.Length == 0) continue;
        m[k] = vals[vals.Length / 2];
        if (k is "p50_ns" or "p99_ns")
        {
            m[k + "_min"] = vals[0];
            m[k + "_max"] = vals[^1];
        }
    }
    agg.Add(new Case { Suite = g.Key.Suite, Name = g.Key.Name, Metrics = m });
}

Directory.CreateDirectory(outDir);
var env = StoreCommon.Env();
var json = JsonSerializer.Serialize(new Bundle(env, rounds, agg, prov), new JsonSerializerOptions { WriteIndented = true });
File.WriteAllText(Path.Combine(outDir, "bench.json"), json);

var sb = new System.Text.StringBuilder();
sb.AppendLine(prov.Describe());
sb.AppendLine($"env : {env.os} / {env.arch} / {env.cores} cores / .NET {env.dotnet}");
sb.AppendLine($"time: {env.timestamp}   rounds: {rounds} (warmup {warmup} discarded)");
sb.AppendLine($"cfg : count={count} payload={payload}B batch={batch} commitEvery={commitEvery}");
sb.AppendLine($"data: {StoreCommon.DataDir}   <- 所有磁盘数字来自该目录（G 盘）");
foreach (var g in agg.GroupBy(c => c.Suite))
{
    sb.AppendLine();
    sb.AppendLine($"## {g.Key}");
    foreach (var c in g)
    {
        var parts = c.Metrics
            .Where(kv => !kv.Key.EndsWith("_min") && !kv.Key.EndsWith("_max"))
            .Select(kv =>
            {
                if ((kv.Key == "p50_ns" || kv.Key == "p99_ns")
                    && c.Metrics.TryGetValue(kv.Key + "_min", out var lo)
                    && c.Metrics.TryGetValue(kv.Key + "_max", out var hi))
                    return $"{kv.Key}={kv.Value:G5} [{lo:G5}~{hi:G5}]";
                return $"{kv.Key}={kv.Value:G5}";
            });
        sb.AppendLine($"  {c.Name,-44} " + string.Join("   ", parts));
    }
}
var text = sb.ToString();
File.WriteAllText(Path.Combine(outDir, "bench.txt"), text);
Console.WriteLine(text);
StoreCommon.Index(prov, outDir, agg);
StoreCommon.CleanupAll();
return 0;

static async Task<List<Case>> Safe(string name, Func<Task<List<Case>>> f)
{
    try { return await f(); }
    catch (Exception e)
    {
        Console.Error.WriteLine($"[{name}] 失败: {e.GetType().Name}: {e.Message}");
        return [Case.Error(name, "ERROR")];
    }
}

internal sealed record BenchConfig(int Count, int Payload, int Batch, int CommitEvery);

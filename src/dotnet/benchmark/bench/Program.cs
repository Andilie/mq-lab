using System.Text.Json;

int rounds = 3;
int warmup = 2;
string? outDir = null;   // 不传 --out 时自动落 results/<runId>
string? baselinePath = null;
string suitesArg = "all";
string? dataDir = null;

for (int i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--rounds" when i + 1 < args.Length: rounds = int.Parse(args[++i]); break;
        case "--warmup" when i + 1 < args.Length: warmup = int.Parse(args[++i]); break;
        case "--out" when i + 1 < args.Length: outDir = args[++i]; break;
        case "--baseline" when i + 1 < args.Length: baselinePath = args[++i]; break;
        case "--suites" when i + 1 < args.Length: suitesArg = args[++i]; break;
        case "--data" when i + 1 < args.Length: dataDir = args[++i]; break;
        default:
            Console.Error.WriteLine($"未知参数 {args[i]}");
            Console.Error.WriteLine("可用：--rounds N  --warmup N  --out DIR  --baseline FILE  --suites LIST  --data DIR");
            return 2;
    }
}

if (dataDir is not null) Common.UseDataDir(dataDir);

string[] known = ["pool", "transport", "pipe", "mmap", "quorum", "index", "sendfile", "pipeline"];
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

// 溯源在开跑前确定：runId 同时作为默认输出目录名，文档可稳定引用
var config = new Dictionary<string, string>
{
    ["rounds"] = rounds.ToString(), ["warmup"] = warmup.ToString(),
    ["suites"] = string.Join(",", selected), ["data"] = Common.DataDir,
};
var seed = Provenance.Create("bench", args, config);
outDir ??= Path.Combine(Provenance.RepoRoot(), "results", seed.RunId);
var prov = seed.WithOut(outDir);
Console.Error.WriteLine($"run : {prov.RunId}   git: {prov.GitSha[..Math.Min(7, prov.GitSha.Length)]}{(prov.Dirty ? " (dirty)" : "")}");
Console.Error.WriteLine($"out : {outDir}");
Console.Error.WriteLine($"套件: {string.Join(", ", selected)}");

var all = new List<Case>();
for (int r = -warmup; r < rounds; r++)
{
    bool warm = r < 0;
    var bag = warm ? new List<Case>() : all;

    Console.Error.WriteLine(warm ? $"== warmup {-r}/{warmup} ==" : $"== round {r + 1}/{rounds} ==");
    if (On("pool")) bag.AddRange(await Safe("pool", Suites.Pool));
    if (On("transport")) bag.AddRange(await Safe("transport", Suites.Transport));
    if (On("pipe")) bag.AddRange(await Safe("pipe", Suites.Pipe));
    if (On("mmap")) bag.AddRange(await Safe("mmap", Suites.Mmap));
    if (On("quorum")) bag.AddRange(await Safe("quorum", Suites.Quorum));
    if (On("index")) bag.AddRange(await Safe("index", () => Task.FromResult(Suites.Index())));
    if (On("sendfile")) bag.AddRange(await Safe("sendfile", Suites.Sendfile));
    if (On("pipeline")) bag.AddRange(await Safe("pipeline", Suites.Pipeline));
}

// 跨轮次：中位数 + 跨轮 min/max（离散度）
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
var env = Common.Env();
var json = JsonSerializer.Serialize(new Bundle(env, rounds, agg, prov), new JsonSerializerOptions { WriteIndented = true });
File.WriteAllText(Path.Combine(outDir, "bench.json"), json);

var sb = new System.Text.StringBuilder();
sb.AppendLine(prov.Describe());
sb.AppendLine($"env : {env.os} / {env.arch} / {env.cores} cores / .NET {env.dotnet}");
sb.AppendLine($"time: {env.timestamp}   rounds: {rounds} (warmup {warmup} discarded)");
sb.AppendLine($"data: {Common.DataDir}   <- 磁盘相关数字受此目录所在盘影响");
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
        sb.AppendLine($"  {c.Name,-42} " + string.Join("   ", parts));
    }
}
var text = sb.ToString();
File.WriteAllText(Path.Combine(outDir, "bench.txt"), text);
Console.WriteLine(text);
Common.Index(prov, outDir, agg);

if (baselinePath is not null && File.Exists(baselinePath))
{
    Console.WriteLine("## 与基线比对（p50_ns，涨幅 >25% 判为退化）");
    var baseline = JsonSerializer.Deserialize<Bundle>(File.ReadAllText(baselinePath));
    bool bad = false;
    if (baseline is not null)
    {
        foreach (var b in baseline.cases)
        {
            var cur = agg.FirstOrDefault(c => c.Suite == b.Suite && c.Name == b.Name);
            if (cur is null) continue;
            if (!b.Metrics.TryGetValue("p50_ns", out var bp) || bp <= 0) continue;
            if (!cur.Metrics.TryGetValue("p50_ns", out var cp)) continue;

            double d = (cp - bp) / bp * 100;
            bool reg = d > 25;
            if (reg) bad = true;
            Console.WriteLine($"  {(reg ? "REGRESS" : "ok     ")} {b.Suite}/{b.Name,-34} {bp,10:N0} → {cp,10:N0}  ({d:+0.0;-0.0}%)");
        }
    }
    if (bad) Environment.ExitCode = 1;
}

return 0;

static async Task<List<Case>> Safe(string name, Func<Task<List<Case>>> f)
{
    try { return await f(); }
    catch (Exception e)
    {
        Console.Error.WriteLine($"[{name}] 失败: {e.GetType().Name}: {e.Message}");
        return new List<Case> { Case.Error(name, "ERROR") };
    }
}

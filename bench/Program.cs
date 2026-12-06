using System.Text.Json;

int rounds = 3;
string outDir = "bench-results";
string? baselinePath = null;
string suitesArg = "all";
string? dataDir = null;

for (int i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--rounds" when i + 1 < args.Length: rounds = int.Parse(args[++i]); break;
        case "--out" when i + 1 < args.Length: outDir = args[++i]; break;
        case "--baseline" when i + 1 < args.Length: baselinePath = args[++i]; break;
        case "--suites" when i + 1 < args.Length: suitesArg = args[++i]; break;
        case "--data" when i + 1 < args.Length: dataDir = args[++i]; break;
        default:
            Console.Error.WriteLine($"未知参数 {args[i]}");
            Console.Error.WriteLine("可用：--rounds N  --out DIR  --baseline FILE  --suites LIST  --data DIR");
            return 2;
    }
}

if (dataDir is not null) Common.UseDataDir(dataDir);

string[] known = ["pool", "transport", "pipe", "mmap", "quorum", "index"];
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
Console.Error.WriteLine($"套件: {string.Join(", ", selected)}");

var all = new List<Case>();
for (int r = 0; r < rounds; r++)
{
    Console.Error.WriteLine($"== round {r + 1}/{rounds} ==");
    if (On("pool")) all.AddRange(await Safe("pool", Suites.Pool));
    if (On("transport")) all.AddRange(await Safe("transport", Suites.Transport));
    if (On("pipe")) all.AddRange(await Safe("pipe", Suites.Pipe));
    if (On("mmap")) all.AddRange(await Safe("mmap", Suites.Mmap));
    if (On("quorum")) all.AddRange(await Safe("quorum", Suites.Quorum));
    if (On("index")) all.AddRange(await Safe("index", () => Task.FromResult(Suites.Index())));
}

// 跨轮次取中位数
var agg = new List<Case>();
foreach (var g in all.GroupBy(c => (c.Suite, c.Name)))
{
    var keys = g.SelectMany(x => x.Metrics.Keys).Distinct().ToArray();
    var m = new Dictionary<string, double>();
    foreach (var k in keys)
    {
        var vals = g.Select(x => x.Metrics.TryGetValue(k, out var v) ? v : double.NaN)
                    .Where(v => !double.IsNaN(v)).OrderBy(v => v).ToArray();
        if (vals.Length > 0) m[k] = vals[vals.Length / 2];
    }
    agg.Add(new Case { Suite = g.Key.Suite, Name = g.Key.Name, Metrics = m });
}

Directory.CreateDirectory(outDir);
var env = Common.Env();
var json = JsonSerializer.Serialize(new Bundle(env, rounds, agg), new JsonSerializerOptions { WriteIndented = true });
File.WriteAllText(Path.Combine(outDir, "bench.json"), json);

var sb = new System.Text.StringBuilder();
sb.AppendLine($"env : {env.os} / {env.arch} / {env.cores} cores / .NET {env.dotnet}");
sb.AppendLine($"time: {env.timestamp}   rounds: {rounds}");
sb.AppendLine($"data: {Common.DataDir}   <- 磁盘相关数字受此目录所在盘影响");
foreach (var g in agg.GroupBy(c => c.Suite))
{
    sb.AppendLine();
    sb.AppendLine($"## {g.Key}");
    foreach (var c in g)
        sb.AppendLine($"  {c.Name,-42} " + string.Join("   ", c.Metrics.Select(kv => $"{kv.Key}={kv.Value:G5}")));
}
var text = sb.ToString();
File.WriteAllText(Path.Combine(outDir, "bench.txt"), text);
Console.WriteLine(text);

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

using System.Diagnostics;
using System.Text;
using System.Text.Json.Serialization;

/// <summary>
/// 一次基准运行的身份与配方。写入 bench.json，使结果在不依赖目录名的情况下可溯源、可复跑。
/// 两个 harness（bench / storebench）共用本文件，避免两份实现漂移。
/// </summary>
internal sealed record Provenance(
    [property: JsonPropertyName("run_id")] string RunId,
    [property: JsonPropertyName("git_sha")] string GitSha,
    [property: JsonPropertyName("dirty")] bool Dirty,
    [property: JsonPropertyName("command")] string Command,
    [property: JsonPropertyName("config")] Dictionary<string, string> Config)
{
    /// <summary>从 git 读 HEAD；非 git 环境或失败时返回 "unknown"，不让基准因溯源失败而中断。</summary>
    static string GitHead()
    {
        try
        {
            var psi = new ProcessStartInfo("git", "rev-parse HEAD")
            {
                RedirectStandardOutput = true, RedirectStandardError = true,
                UseShellExecute = false, CreateNoWindow = true,
                WorkingDirectory = AppContext.BaseDirectory,
            };
            // 从基目录向上找 .git（构建后 bin/ 在源码树下）
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir != null && !Directory.Exists(Path.Combine(dir.FullName, ".git"))) dir = dir.Parent;
            if (dir != null) psi.WorkingDirectory = dir.FullName;
            using var p = Process.Start(psi);
            var sha = p?.StandardOutput.ReadToEnd().Trim();
            p?.WaitForExit(2000);
            return string.IsNullOrEmpty(sha) ? "unknown" : sha;
        }
        catch { return "unknown"; }
    }

    static bool IsDirty()
    {
        try
        {
            var psi = new ProcessStartInfo("git", "status --porcelain")
            {
                RedirectStandardOutput = true, RedirectStandardError = true,
                UseShellExecute = false, CreateNoWindow = true,
            };
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir != null && !Directory.Exists(Path.Combine(dir.FullName, ".git"))) dir = dir.Parent;
            if (dir != null) psi.WorkingDirectory = dir.FullName;
            using var p = Process.Start(psi);
            var outp = p?.StandardOutput.ReadToEnd();
            p?.WaitForExit(2000);
            return !string.IsNullOrWhiteSpace(outp);
        }
        catch { return false; }
    }

    /// <summary>runId = UTC 时间戳 + sha 前 7 位；同一秒同一 commit 重复跑也用 index 消歧。</summary>
    public static Provenance Create(string harness, string[] args, Dictionary<string, string> config)
    {
        var sha = GitHead();
        var shortSha = sha.Length >= 7 ? sha[..7] : sha;
        var stamp = DateTime.UtcNow.ToString("yyyyMMdd-HHmmss");
        var cmd = new StringBuilder();
        foreach (var a in args)
        {
            if (cmd.Length > 0) cmd.Append(' ');
            cmd.Append(a.Contains(' ') ? $"\"{a}\"" : a);
        }
        var full = new Dictionary<string, string>(config) { ["harness"] = harness };
        return new Provenance($"{stamp}-{shortSha}", sha, IsDirty(), cmd.ToString(), full);
    }

    /// <summary>记录最终输出目录到配方（runId 决定目录后回填）。</summary>
    public Provenance WithOut(string outDir)
    {
        var cfg = new Dictionary<string, string>(Config) { ["out"] = outDir };
        return this with { Config = cfg };
    }

    /// <summary>从当前目录向上找仓库根，让默认输出稳定落在根 results/，不受 cwd 影响。</summary>
    public static string RepoRoot()
    {
        var dir = new DirectoryInfo(Directory.GetCurrentDirectory());
        while (dir != null)
        {
            if (Directory.Exists(Path.Combine(dir.FullName, ".git")))
                return dir.FullName;
            dir = dir.Parent;
        }
        return Directory.GetCurrentDirectory();
    }

    /// <summary>人读摘要，追加到 bench.txt 头部。</summary>
    public string Describe() =>
        $"run  : {RunId}\n" +
        $"git  : {GitSha}{(Dirty ? " (工作树有未提交改动)" : "")}\n" +
        $"cmd  : dotnet run -c Release --project {Config.GetValueOrDefault("harness", "?")} -- {Command}\n" +
        $"cfg  : {string.Join(" ", Config.Where(kv => kv.Key != "harness" && kv.Key != "out").Select(kv => $"{kv.Key}={kv.Value}"))}";
}

using Microsoft.Extensions.Logging;
using ZLogger;

/// <summary>
/// 日志路径验证：ZLogger 纯文本/JSON 文件输出 vs 微软 ILogger 自定义文件 provider vs 直接 StreamWriter。
/// 关注点是每条日志的分配、吞吐与落盘正确性，而非格式化结果的美观度。
/// </summary>
static class ZLogSuite
{
    public static Task<List<Case>> Run(BenchConfig cfg)
    {
        var res = new List<Case>();
        res.Add(DirectCase(cfg));
        res.Add(MsLoggerCase(cfg));
        res.Add(ZLogCase(cfg, "zlog_plain_file", json: false));
        res.Add(ZLogCase(cfg, "zlog_json_file", json: true));
        res.Add(ZLogBufferedStreamCase(cfg));
        return Task.FromResult(res);
    }

    static Case DirectCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("zlog-direct");
        var path = Path.Combine(dir, "direct.log");
        try
        {
            Case c;
            using (var writer = new StreamWriter(path, false, System.Text.Encoding.UTF8, 1 << 16))
            {
                c = StoreCommon.Measure("zlog", "direct_streamwriter", cfg.Count,
                    i => writer.WriteLine($"seq {i} val {i * 3 + 1}"));
            }
            return Finish(c, path, cfg);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[zlog] direct: {e.GetType().Name}: {e.Message}");
            return Case.Error("zlog", "direct_streamwriter");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case MsLoggerCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("zlog-ms");
        var path = Path.Combine(dir, "ms.log");
        try
        {
            Case c;
            using (var writer = new StreamWriter(path, false, System.Text.Encoding.UTF8, 1 << 16))
            using (var factory = LoggerFactory.Create(logging =>
            {
                logging.ClearProviders();
                logging.SetMinimumLevel(LogLevel.Information);
                logging.AddProvider(new StreamLoggerProvider(writer));
            }))
            {
                var logger = factory.CreateLogger("bench");
                c = StoreCommon.Measure("zlog", "ms_ilogger_streamwriter", cfg.Count,
                    i => logger.LogInformation("seq {Seq} val {Val}", i, i * 3 + 1));
            }
            return Finish(c, path, cfg);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[zlog] ms logger: {e.GetType().Name}: {e.Message}");
            return Case.Error("zlog", "ms_ilogger_streamwriter");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case ZLogCase(BenchConfig cfg, string name, bool json)
    {
        var dir = StoreCommon.NewDir("zlog-native");
        var path = Path.Combine(dir, "zlog.log");
        try
        {
            Case c;
            using (var factory = LoggerFactory.Create(logging =>
            {
                logging.ClearProviders();
                logging.SetMinimumLevel(LogLevel.Information);
                if (json) logging.AddZLoggerFile(path, o => o.UseJsonFormatter());
                else logging.AddZLoggerFile(path);
            }))
            {
                var logger = factory.CreateLogger("bench");
                c = StoreCommon.Measure("zlog", name, cfg.Count,
                    i => logger.ZLogInformation($"seq {i} val {i * 3 + 1}"));
            }
            return Finish(c, path, cfg);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[zlog] {name}: {e.GetType().Name}: {e.Message}");
            return Case.Error("zlog", name);
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    /// <summary>
    /// ZLogger 默认的 AddZLoggerFile 用 bufferSize=1 的 FileStream（每条一次系统调用）。
    /// 这个变体换成 64KB BufferedStream，用来区分"ZLogger 格式化慢"还是"默认文件策略慢"。
    /// </summary>
    static Case ZLogBufferedStreamCase(BenchConfig cfg)
    {
        var dir = StoreCommon.NewDir("zlog-buffered");
        var path = Path.Combine(dir, "zlog-buffered.log");
        try
        {
            Case c;
            using (var fs = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.ReadWrite, 1, false))
            using (var buffered = new BufferedStream(fs, 1 << 16))
            using (var factory = LoggerFactory.Create(logging =>
            {
                logging.ClearProviders();
                logging.SetMinimumLevel(LogLevel.Information);
                logging.AddZLoggerStream(buffered);
            }))
            {
                var logger = factory.CreateLogger("bench");
                c = StoreCommon.Measure("zlog", "zlog_plain_buffered_stream", cfg.Count,
                    i => logger.ZLogInformation($"seq {i} val {i * 3 + 1}"));
            }
            return Finish(c, path, cfg);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[zlog] buffered stream: {e.GetType().Name}: {e.Message}");
            return Case.Error("zlog", "zlog_plain_buffered_stream");
        }
        finally { StoreCommon.TryDeleteDir(dir); }
    }

    static Case Finish(Case c, string path, BenchConfig cfg)
    {
        long bytes = new FileInfo(path).Length;
        double msgPerSec = c.Metrics["msg_per_s"];
        c.Metrics["MBps"] = bytes / 1048576.0 / (cfg.Count / (msgPerSec <= 0 ? 1 : msgPerSec));
        c.Metrics["bytes_on_disk"] = bytes;
        c.Metrics["ok"] = bytes > 0 ? 1 : 0;
        return c;
    }
}

sealed class StreamLoggerProvider(StreamWriter writer) : ILoggerProvider
{
    public ILogger CreateLogger(string categoryName) => new StreamLogger(writer);
    public void Dispose() { }
}

sealed class StreamLogger(StreamWriter writer) : ILogger
{
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                            Func<TState, Exception?, string> formatter)
    {
        if (!IsEnabled(logLevel)) return;
        writer.WriteLine(formatter(state, exception));
    }
}

using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;

const int Frame = 512 * 1024;
const int Iters = 300;
const int Warmup = 10;
const int Port = 8091;

long serverTicks = 0;      // 服务端读 body 的累计耗时（tick）
long serverCount = 0;
long serverBytes = 0;

var builder = WebApplication.CreateBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, Port, l => l.Protocols = HttpProtocols.Http2));

var app = builder.Build();
app.MapPost("/raw", async ctx =>
{
    long t0 = Stopwatch.GetTimestamp();
    var buf = ArrayPool<byte>.Shared.Rent(64 * 1024);
    long total = 0;
    try
    {
        int n;
        while ((n = await ctx.Request.Body.ReadAsync(buf)) > 0) total += n;
    }
    finally { ArrayPool<byte>.Shared.Return(buf); }

    long dt = Stopwatch.GetTimestamp() - t0;
    Interlocked.Add(ref serverTicks, dt);
    Interlocked.Increment(ref serverCount);
    Interlocked.Add(ref serverBytes, total);

    ctx.Response.ContentLength = 0;
});

await app.StartAsync();

var payload = new byte[Frame];
Random.Shared.NextBytes(payload);

using var handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
using var client = new HttpClient(handler)
{
    DefaultRequestVersion = HttpVersion.Version20,
    DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
    Timeout = TimeSpan.FromSeconds(30),
};

async Task Op()
{
    using var content = new ByteArrayContent(payload);
    using var r = await client.PostAsync($"http://127.0.0.1:{Port}/raw", content);
    r.EnsureSuccessStatusCode();
}

for (int i = 0; i < Warmup; i++) await Op();
Interlocked.Exchange(ref serverTicks, 0);
Interlocked.Exchange(ref serverCount, 0);
Interlocked.Exchange(ref serverBytes, 0);

var lat = new double[Iters];
var sw = Stopwatch.StartNew();
for (int i = 0; i < Iters; i++)
{
    long t = Stopwatch.GetTimestamp();
    await Op();
    lat[i] = (Stopwatch.GetTimestamp() - t) * 1e9 / Stopwatch.Frequency;
}
sw.Stop();

Array.Sort(lat);
double p50 = lat[lat.Length / 2] / 1000;
double mbps = (double)Frame * Iters / 1048576 / sw.Elapsed.TotalSeconds;

double serverUsAvg = serverTicks * 1e6 / Stopwatch.Frequency / serverCount;
double serverUsTotal = serverTicks * 1e6 / Stopwatch.Frequency;

Console.WriteLine($"round-trip          p50 {p50:F1} us   {mbps:F0} MB/s");
Console.WriteLine($"服务端读 body 平均    {serverUsAvg:F1} us    （{serverUsAvg / p50 * 100:F0}% 的 round-trip）");
Console.WriteLine($"服务端读 body 总耗时  {serverUsTotal / 1000:F1} ms / 客户端总耗时 {sw.Elapsed.TotalMilliseconds:F1} ms" +
                  $"  ({serverUsTotal / 1000 / sw.Elapsed.TotalMilliseconds * 100:F0}%)");
Console.WriteLine($"校验：服务端收到 {serverBytes / 1024 / 1024} MB，期望 {(long)Frame * Iters / 1024 / 1024} MB");

await app.StopAsync();
return 0;

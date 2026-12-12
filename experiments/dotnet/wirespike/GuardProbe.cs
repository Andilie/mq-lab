using System.Buffers.Binary;
using System.Net.Sockets;

namespace WireSpike;

/// <summary>
/// 防护验证：版本越界校验 + 边界检查。
/// 用法：wirespike guard --ours 127.0.0.1:9092
/// </summary>
public static class GuardProbe
{
    public static async Task<int> RunAsync(string[] args)
    {
        string ours = GetArg(args, "--ours") ?? "127.0.0.1:9092";
        int pass = 0, total = 0;

        // 用例 1：正常 ApiVersions v0 → 应有响应，error_code=0
        total++;
        var normal = Frame(ApiVersions: 0);
        try
        {
            var resp = await SendAsync(ours, normal);
            short err = BinaryPrimitives.ReadInt16BigEndian(resp.AsSpan(4, 2)); // resp = corr(4) + error_code(2)
            if (err == 0) { Console.WriteLine("[guard] PASS 正常 ApiVersions v0 → error_code=0"); pass++; }
            else Console.WriteLine($"[guard] FAIL 正常 ApiVersions v0 → error_code={err}");
        }
        catch (Exception e) { Console.WriteLine($"[guard] FAIL 正常 ApiVersions v0 → {e.GetType().Name}: {e.Message}"); }

        // 用例 2：越界 ApiVersions v99 → 应回 v0 版本表，error_code=35 (UNSUPPORTED_VERSION)
        total++;
        var tooNew = Frame(ApiVersions: 99);
        try
        {
            var resp = await SendAsync(ours, tooNew);
            short err = BinaryPrimitives.ReadInt16BigEndian(resp.AsSpan(4, 2));
            if (err == 35) { Console.WriteLine("[guard] PASS 越界 ApiVersions v99 → error_code=35 + 版本表"); pass++; }
            else Console.WriteLine($"[guard] FAIL 越界 ApiVersions v99 → error_code={err}（期望 35）");
        }
        catch (Exception e) { Console.WriteLine($"[guard] FAIL 越界 ApiVersions v99 → {e.GetType().Name}: {e.Message}"); }

        // 用例 3：越界 Produce v99（非 ApiVersions）→ 应关连接，无响应
        total++;
        var badProduce = Frame(Produce: 99);
        try
        {
            var resp = await SendAsync(ours, badProduce);
            Console.WriteLine($"[guard] FAIL 越界 Produce v99 → 竟收到 {resp.Length}B 响应（期望关连接）");
        }
        catch (EOFException)
        {
            Console.WriteLine("[guard] PASS 越界 Produce v99 → 连接关闭，未读 body"); pass++;
        }
        catch (Exception e) { Console.WriteLine($"[guard] FAIL 越界 Produce v99 → {e.GetType().Name}: {e.Message}"); }

        // 用例 4：截断帧（声明 10B 但只发 4B）→ 边界检查应触发，连接关闭
        total++;
        try
        {
            await SendRawTruncated(ours);
            Console.WriteLine("[guard] FAIL 截断帧 → 竟收到完整响应（期望关连接）");
        }
        catch (EOFException)
        {
            Console.WriteLine("[guard] PASS 截断帧 → 边界检查触发，连接关闭"); pass++;
        }
        catch (Exception e) { Console.WriteLine($"[guard] FAIL 截断帧 → {e.GetType().Name}: {e.Message}"); }

        Console.WriteLine($"[guard] 结果: {pass}/{total}");
        return pass == total ? 0 : 1;
    }

    private static byte[] Frame(short? ApiVersions = null, short? Produce = null)
    {
        var body = new List<byte>();
        void I16(short v) { body.Add((byte)(v >> 8)); body.Add((byte)v); }
        void I32(int v) { body.Add((byte)(v >> 24)); body.Add((byte)(v >> 16)); body.Add((byte)(v >> 8)); body.Add((byte)v); }

        short apiKey = ApiVersions.HasValue ? (short)18 : (short)0;
        short version = ApiVersions ?? Produce ?? 0;
        I16(apiKey); I16(version); I32(1); I16(-1); // header: client_id=null

        var frame = new byte[4 + body.Count];
        BinaryPrimitives.WriteInt32BigEndian(frame, body.Count);
        body.CopyTo(frame, 4);
        return frame;
    }

    /// <summary>声明 length=20 但只发 8 字节 payload → reader 边界检查应拦。</summary>
    private static async Task SendRawTruncated(string endpoint)
    {
        string host = endpoint.Split(':')[0];
        int port = int.Parse(endpoint.Split(':')[1]);
        using var client = new TcpClient();
        await client.ConnectAsync(host, port);
        await using var stream = client.GetStream();
        var frame = new byte[12];
        BinaryPrimitives.WriteInt32BigEndian(frame, 20); // 谎报 20 字节
        frame[4] = 0; frame[5] = 0; frame[6] = 0; frame[7] = 3;   // apiKey=3 Metadata
        frame[8] = 0; frame[9] = 0; frame[10] = 0; frame[11] = 0; // version=0
        await stream.WriteAsync(frame);
        var one = new byte[1];
        int n = await stream.ReadAsync(one);
        if (n == 0) throw new EOFException("连接关闭（边界检查生效）");
        throw new Exception($"收到 {n} 字节响应（期望连接关闭）");
    }

    private sealed class EOFException(string msg) : Exception(msg);

    private static async Task<byte[]> SendAsync(string endpoint, byte[] frame)
    {
        string host = endpoint.Split(':')[0];
        int port = int.Parse(endpoint.Split(':')[1]);
        using var client = new TcpClient();
        await client.ConnectAsync(host, port);
        await using var stream = client.GetStream();
        await stream.WriteAsync(frame);
        var lenBuf = new byte[4];
        int got = 0;
        while (got < 4)
        {
            int n = await stream.ReadAsync(lenBuf.AsMemory(got));
            if (n == 0) throw new EOFException("EOF reading length");
            got += n;
        }
        int len = BinaryPrimitives.ReadInt32BigEndian(lenBuf);
        var resp = new byte[len];
        got = 0;
        while (got < len)
        {
            int n = await stream.ReadAsync(resp.AsMemory(got));
            if (n == 0) throw new EOFException("EOF reading body");
            got += n;
        }
        return resp;
    }

    private static string? GetArg(string[] args, string name)
    {
        int i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
    }
}

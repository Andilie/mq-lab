using System.Buffers.Binary;
using System.Net.Sockets;

namespace WireSpike;

/// <summary>
/// 差分测试骨架：同一 Kafka 请求发给我们和对端 broker，逐字节比对响应。
/// 用法：wirespike diff --ours 127.0.0.1:19099 --ref <真Kafka:9092>
/// 若 --ref 省略，只做自洽性检查（同一请求两次响应一致）。
///
/// 这是 Gate 0 差分测试的骨架——完整的 API×版本矩阵在 Gate 1 扩充。
/// 目前覆盖 ApiVersions v0：它是所有客户端的第一步，也是最关键的握手。
/// </summary>
public static class DiffProbe
{
    public static async Task<int> RunAsync(string[] args)
    {
        string ours = GetArg(args, "--ours") ?? "127.0.0.1:9092";
        string? reference = GetArg(args, "--ref");

        // ApiVersions v0 请求帧： [len][api_key=18][version=0][corr=1][client_id=null][body 空]
        byte[] request = BuildApiVersionsV0(correlationId: 1);
        Console.WriteLine($"[diff] 请求帧 ({request.Length}B): {Convert.ToHexString(request)}");

        byte[] respOurs = await SendAsync(ours, request);
        Console.WriteLine($"[diff] ours ({respOurs.Length}B): {Convert.ToHexString(respOurs)}");

        if (reference is null)
        {
            byte[] again = await SendAsync(ours, request);
            bool stable = respOurs.AsSpan().SequenceEqual(again);
            Console.WriteLine($"[diff] 自洽性: {(stable ? "PASS 两次一致" : "FAIL 响应不稳定")}");
            return stable ? 0 : 1;
        }

        byte[] respRef = await SendAsync(reference, request);
        Console.WriteLine($"[diff] ref  ({respRef.Length}B): {Convert.ToHexString(respRef)}");

        // 逐字节比对；不同不一定是 bug（网关不必支持全部 API/版本），
        // 但差异点要能解释。这里只做机械比对 + 关键字段提示。
        bool same = respOurs.AsSpan().SequenceEqual(respRef);
        Console.WriteLine($"[diff] 逐字节: {(same ? "PASS" : "DIFF（需人工归因）")}");
        if (!same)
        {
            int n = Math.Min(respOurs.Length, respRef.Length);
            int first = Enumerable.Range(0, n).FirstOrDefault(i => respOurs[i] != respRef[i], n);
            Console.WriteLine($"[diff] 首个差异字节 @{first}: ours={respOurs[first]:x2} ref={respRef[first]:x2}");
        }
        return 0; // 差分是诊断工具，差异不等于失败
    }

    private static byte[] BuildApiVersionsV0(int correlationId)
    {
        var body = new List<byte>();
        void I16(short v) { body.Add((byte)(v >> 8)); body.Add((byte)v); }
        void I32(int v) { body.Add((byte)(v >> 24)); body.Add((byte)(v >> 16)); body.Add((byte)(v >> 8)); body.Add((byte)v); }
        I16(18);            // api_key = ApiVersions
        I16(0);             // version = 0
        I32(correlationId);
        I16(-1);            // client_id = null
        var frame = new byte[4 + body.Count];
        BinaryPrimitives.WriteInt32BigEndian(frame, body.Count);
        body.CopyTo(frame, 4);
        return frame;
    }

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
        while (got < 4) { int n = await stream.ReadAsync(lenBuf.AsMemory(got)); if (n == 0) throw new IOException("EOF reading length"); got += n; }
        int len = BinaryPrimitives.ReadInt32BigEndian(lenBuf);
        var resp = new byte[len];
        got = 0;
        while (got < len) { int n = await stream.ReadAsync(resp.AsMemory(got)); if (n == 0) throw new IOException("EOF reading body"); got += n; }
        return resp;
    }

    private static string? GetArg(string[] args, string name)
    {
        int i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
    }
}

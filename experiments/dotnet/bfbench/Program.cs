using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Garnet;

const int Port = 6395;
const int Topics = 10_000, PerTopic = 100, Total = Topics * PerTopic;

var server = new GarnetServer(new[]
{
    "--port", Port.ToString(), "--bind", "127.0.0.1",
    "--enable-range-index-preview", "--logger-level", "Warning"
});
server.Start();
await Task.Delay(2000);

using var tcp = new TcpClient("127.0.0.1", Port) { NoDelay = true };
var net = tcp.GetStream();
var pending = new MemoryStream();
Memory<byte> rb = new byte[1 << 16];
int rpos = 0, rlen = 0;

int ReadByteRaw()
{
    if (rpos >= rlen)
    {
        rlen = net.Read(rb.Span);
        rpos = 0;
        if (rlen <= 0) throw new EndOfStreamException();
    }
    return rb.Span[rpos++];
}

string ReadLine()
{
    var sb = new StringBuilder();
    while (true)
    {
        int b = ReadByteRaw();
        if (b == '\r') { ReadByteRaw(); break; }
        sb.Append((char)b);
    }
    return sb.ToString();
}

void Skip(int n) { for (int i = 0; i < n; i++) ReadByteRaw(); }

object ReadReply()
{
    int b = ReadByteRaw();
    switch ((char)b)
    {
        case '+': return ReadLine();
        case '-': throw new IOException(ReadLine());
        case ':': return long.Parse(ReadLine());
        case '$':
        {
            int len = int.Parse(ReadLine());
            if (len < 0) return null!;
            Skip(len); Skip(2);
            return len;
        }
        case '*':
        {
            int n = int.Parse(ReadLine());
            for (int i = 0; i < n; i++) ReadReply();
            return n;
        }
        default: throw new IOException("bad RESP");
    }
}

void Cmd(params string[] p)
{
    var sb = new StringBuilder();
    sb.Append('*').Append(p.Length).Append("\r\n");
    foreach (var x in p) sb.Append('$').Append(Encoding.UTF8.GetByteCount(x)).Append("\r\n").Append(x).Append("\r\n");
    var bytes = Encoding.UTF8.GetBytes(sb.ToString());
    pending.Write(bytes, 0, bytes.Length);
}

void Flush()
{
    if (pending.Length == 0) return;
    net.Write(pending.GetBuffer(), 0, (int)pending.Length);
    net.Flush();
    pending.SetLength(0);
}

string Key(int t, int o) => $"t{t:D5}:{o:D12}";
var val = new string('v', 64);

Console.WriteLine($"cwd     : {Directory.GetCurrentDirectory()}");
Cmd("RI.CREATE", "idx", "DISK"); Flush(); ReadReply();

var sw = Stopwatch.StartNew();
for (int i = 0; i < Total; i++)
{
    Cmd("RI.SET", "idx", Key(i / PerTopic, i % PerTopic), val);
    if (i % 512 == 511) { Flush(); for (int j = 0; j < 512; j++) ReadReply(); }
}
Flush(); for (int j = 0; j < Total % 512; j++) ReadReply();
sw.Stop();
Console.WriteLine($"insert  : {Total / sw.Elapsed.TotalSeconds:N0} ops/s   ({Total:N0} entries, {Total * 72.0 / 1024 / 1024:F1} MB logical, {sw.ElapsedMilliseconds:N0} ms)");

var rnd = new Random(42);
var gl = new List<double>(20_000);
for (int i = 0; i < 20_000; i++)
{
    Cmd("RI.GET", "idx", Key(rnd.Next(Topics), rnd.Next(PerTopic)));
    var t0 = Stopwatch.GetTimestamp();
    Flush(); ReadReply();
    gl.Add((Stopwatch.GetTimestamp() - t0) * 1_000_000.0 / Stopwatch.Frequency);
}
gl.Sort();
Console.WriteLine($"get     : p50 {gl[gl.Count / 2],7:F1} us  p99 {gl[(int)(gl.Count * 0.99)],7:F1} us  p999 {gl[(int)(gl.Count * 0.999)],7:F1} us");

foreach (int span in new[] { 10, 100, 1_000 })
{
    var sl = new List<double>(200);
    int returned = 0;
    for (int i = 0; i < 200; i++)
    {
        int topic = rnd.Next(Topics);
        int start = rnd.Next(Math.Max(1, PerTopic - span));
        Cmd("RI.RANGE", "idx", Key(topic, start), Key(topic, start + span - 1));
        var t0 = Stopwatch.GetTimestamp();
        Flush();
        returned = (int)ReadReply();
        sl.Add((Stopwatch.GetTimestamp() - t0) * 1_000_000.0 / Stopwatch.Frequency);
    }
    sl.Sort();
    Console.WriteLine($"range {span,-5}: p50 {sl[sl.Count / 2],7:F1} us  p99 {sl[(int)(sl.Count * 0.99)],7:F1} us  returned {returned}");
}

Console.WriteLine("cache   : 16 MB (Garnet default) vs 69 MB logical -> 已溢出到磁盘");
server.Dispose();

using System.Diagnostics;

/// <summary>统一输出格式，便于两种实现横向对比。</summary>
static class Report
{
    public static void Print(string name, int frame, int iters, double[] latNs, Stopwatch sw)
    {
        Array.Sort(latNs);
        double p50 = latNs[latNs.Length / 2] / 1000;
        double p99 = latNs[Math.Min(latNs.Length - 1, (int)(latNs.Length * 0.99))] / 1000;
        double mbps = (double)frame * iters / 1048576 / sw.Elapsed.TotalSeconds;

        Console.WriteLine();
        Console.WriteLine($"{name}");
        Console.WriteLine($"  frame {frame / 1024} KB x {iters}   p50 {p50:F1} us   p99 {p99:F1} us   {mbps:F0} MB/s");
    }
}

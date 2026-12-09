using System.Reflection;

static class Reflect
{
    public static void Run()
    {
        var asm = Assembly.Load("DotNext.Net.Cluster");
        Console.WriteLine($"DotNext.Net.Cluster {asm.GetName().Version}");
        foreach (var t in asm.GetExportedTypes().OrderBy(t => t.FullName))
            Console.WriteLine(t.FullName);
    }
}

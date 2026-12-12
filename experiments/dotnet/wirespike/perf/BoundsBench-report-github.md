```

BenchmarkDotNet v0.15.8, Windows 10 (10.0.19045.7846/22H2/2022Update)
Intel Core i7-8750H CPU 2.20GHz (Coffee Lake), 1 CPU, 12 logical and 6 physical cores
.NET SDK 11.0.100
  [Host]   : .NET 10.0.11 (10.0.11, 10.0.1126.37416), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.11 (10.0.11, 10.0.1126.37416), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=5  LaunchCount=1  
WarmupCount=3  

```
| Method                              | Mean      | Error     | StdDev    | Ratio | RatioSD | Allocated | Alloc Ratio |
|------------------------------------ |----------:|----------:|----------:|------:|--------:|----------:|------------:|
| &#39;1 current: Ensure + Span property&#39; | 13.574 ns | 1.7014 ns | 0.2633 ns |  1.00 |    0.02 |         - |          NA |
| &#39;2 cached span, Span bounds only&#39;   |  9.676 ns | 1.6650 ns | 0.4324 ns |  0.71 |    0.03 |         - |          NA |
| &#39;3 cached span + explicit Ensure&#39;   | 10.677 ns | 0.5919 ns | 0.0916 ns |  0.79 |    0.02 |         - |          NA |
| &#39;4 entry-validated + Unsafe&#39;        |  6.889 ns | 0.5289 ns | 0.0818 ns |  0.51 |    0.01 |         - |          NA |

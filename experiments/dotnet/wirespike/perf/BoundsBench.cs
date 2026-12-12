using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BenchmarkDotNet.Attributes;

/// <summary>
/// 边界检查策略对照——测的是不同 Reader 实现，不是业务代码。
/// 目标：在保留"损坏帧报干净错误"的前提下，把热路径检查成本压到最低。
/// </summary>
[MemoryDiagnoser]
[WarmupCount(3)]
[IterationCount(5)]
public class BoundsBench
{
    private byte[] _buf = new byte[256];

    [GlobalSetup]
    public void Setup() => Random.Shared.NextBytes(_buf);

    // ① 当前 spike：Ensure + Span property（每次 AsSpan，双重检查）
    private ref struct CurrentReader(byte[] buf)
    {
        private readonly byte[] _b = buf;
        private int _p;
        private ReadOnlySpan<byte> Span => _b.AsSpan(_p);
        private readonly int Remaining => _b.Length - _p;
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private readonly void Ensure(int n)
        {
            if (n < 0 || n > Remaining) throw new InvalidDataException("underflow");
        }
        public int I32() { Ensure(4); var v = BinaryPrimitives.ReadInt32BigEndian(Span); _p += 4; return v; }
        public short I16() { Ensure(2); var v = BinaryPrimitives.ReadInt16BigEndian(Span); _p += 2; return v; }
    }

    // ② 缓存 span 字段 + 只靠 Span 自带检查（无显式 Ensure）
    private ref struct SpanOnlyReader(byte[] buf)
    {
        private ReadOnlySpan<byte> _s = buf;
        public int I32() { var v = BinaryPrimitives.ReadInt32BigEndian(_s); _s = _s[4..]; return v; }
        public short I16() { var v = BinaryPrimitives.ReadInt16BigEndian(_s); _s = _s[2..]; return v; }
    }

    // ③ 缓存 span + 显式 Ensure 但用 Slice（保留干净异常，少一次 AsSpan 构造）
    private ref struct CachedEnsureReader(byte[] buf)
    {
        private ReadOnlySpan<byte> _s = buf;
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private readonly void Ensure(int n)
        {
            if (n > _s.Length) throw new InvalidDataException("underflow");
        }
        public int I32() { Ensure(4); var v = BinaryPrimitives.ReadInt32BigEndian(_s[..4]); _s = _s[4..]; return v; }
        public short I16() { Ensure(2); var v = BinaryPrimitives.ReadInt16BigEndian(_s[..2]); _s = _s[2..]; return v; }
    }

    // ④ 入口一次性校验 + Unsafe.ReadUnaligned（内部零检查）
    // 前置条件：调用前已确认整帧长度 ≥ 所有字段总长（本基准 8 字段=28B，buf=256B，恒成立）
    private ref struct UnsafeReader(byte[] buf)
    {
        private readonly byte[] _b = buf;
        private int _p;
        public int I32()
        {
            // 不做任何检查；调用方保证 frame 合法
            ref byte start = ref MemoryMarshal.GetArrayDataReference(_b);
            uint v = Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref start, _p));
            _p += 4;
            return (int)BinaryPrimitives.ReverseEndianness(v);
        }
        public short I16()
        {
            ref byte start = ref MemoryMarshal.GetArrayDataReference(_b);
            ushort v = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref start, _p));
            _p += 2;
            return (short)BinaryPrimitives.ReverseEndianness(v);
        }
    }

    private const int Iterations = 8;

    [Benchmark(Baseline = true, Description = "1 current: Ensure + Span property")]
    public int Current()
    {
        var r = new CurrentReader(_buf); int s = 0;
        for (int i = 0; i < Iterations; i++) s += r.I16() + r.I32();
        return s;
    }

    [Benchmark(Description = "2 cached span, Span bounds only")]
    public int SpanOnly()
    {
        var r = new SpanOnlyReader(_buf); int s = 0;
        for (int i = 0; i < Iterations; i++) s += r.I16() + r.I32();
        return s;
    }

    [Benchmark(Description = "3 cached span + explicit Ensure")]
    public int CachedEnsure()
    {
        var r = new CachedEnsureReader(_buf); int s = 0;
        for (int i = 0; i < Iterations; i++) s += r.I16() + r.I32();
        return s;
    }

    [Benchmark(Description = "4 entry-validated + Unsafe")]
    public int UnsafeRead()
    {
        var r = new UnsafeReader(_buf); int s = 0;
        for (int i = 0; i < Iterations; i++) s += r.I16() + r.I32();
        return s;
    }
}

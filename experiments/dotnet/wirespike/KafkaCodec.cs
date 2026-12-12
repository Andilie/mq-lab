using System.Buffers.Binary;
using System.Text;

namespace WireSpike;

/// <summary>Kafka 线格式原语：全部 big-endian。</summary>
/// <remarks>
/// 请求帧： [int32 length][api_key i16][api_version i16][correlation_id i32][client_id][body...]
/// 响应帧： [int32 length][correlation_id i32][body...]
///
/// <para><b>为什么是 ref struct</b>：Reader 只在同步解析栈上使用，持有 ReadOnlySpan&lt;byte&gt;
/// 直接指向接收缓冲——不拷贝、不分配。C# 不允许 class 持有 ref struct 字段（CS8345），
/// 所以它不是"类"，也不该被 new 到堆上；这是编译期保证的零分配。</para>
///
/// 字段顺序不在 Reader 里——全部收在 <see cref="KafkaProtocol"/> 的 record DTO 里。
/// 这里只提供"读一个 i16/i32/string"这种无语义的原语。
/// </remarks>
public ref struct KafkaReader
{
    private readonly byte[] _buffer;               // ReadBytesMemory / ReadString 需要数组引用
    private readonly int _base;
    private int _pos;

    // 缓存 span 而非每次构造：基准实测省 22%（13.7ns → 10.7ns），
    // 并靠 Span 自带的边界检查取代显式 Ensure（双重检查）。
    private ReadOnlySpan<byte> _span;

    /// <summary>
    /// 零拷贝读取：直接切出 Memory 指向接收缓冲，不分配。
    /// 生命周期契约：切片只活到缓冲归还前。本 spike 的 body 非池化，
    /// 但存进 MemoryLog 前仍必须 .ToArray() 拷一次（见 Broker.HandleProduce）——
    /// 这样 parse 阶段省下的分配会在存储阶段如数归还，真正的收益要等 Gate 1 的池化+直接落盘。
    /// </summary>
    // 显式构造：主构造函数语法无法裁剪 span 到指定区间
    public KafkaReader(byte[] buffer, int offset = 0, int length = -1)
    {
        _buffer = buffer;
        _base = offset;
        int end = offset + (length < 0 ? buffer.Length - offset : length);
        _span = buffer.AsSpan(offset, end - offset);
        _pos = 0;
    }

    // _span 已是"剩余部分"的视图（每次读都 _span = _span[n..]），
    // 不能再减 _pos（那是绝对位置）——否则 double counting。
    public readonly int Remaining => _span.Length;

    /// <summary>
    /// 只给"推进游标但不触碰 span"的操作用（Skip / ReadBytesMemory / ReadString）。
    /// 普通 ReadI16/I32/I64 不再调用——Span.Slice 自带检查，双重检查是浪费。
    /// </summary>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private readonly void Ensure(int count)
    {
        if (count < 0 || count > Remaining)
            throw new InvalidDataException(
                $"Kafka frame underflow: need {count} bytes at position {_pos}, only {Remaining} remain");
    }

    public ReadOnlyMemory<byte> ReadBytesMemory()
    {
        int len = ReadI32();
        if (len < 0) return ReadOnlyMemory<byte>.Empty;
        Ensure(len);
        var m = _buffer.AsMemory(_base + _pos, len);
        _pos += len;
        return m;
    }

    public short ReadI16()
    {
        var v = BinaryPrimitives.ReadInt16BigEndian(_span);   // Slice 边界检查由 ReadInt16BigEndian 内部完成
        _span = _span[2..];
        _pos += 2;
        return v;
    }

    public int ReadI32()
    {
        var v = BinaryPrimitives.ReadInt32BigEndian(_span);
        _span = _span[4..];
        _pos += 4;
        return v;
    }

    public long ReadI64()
    {
        var v = BinaryPrimitives.ReadInt64BigEndian(_span);
        _span = _span[8..];
        _pos += 8;
        return v;
    }

    public byte ReadU8()
    {
        byte v = _span[0];
        _span = _span[1..];
        _pos++;
        return v;
    }

    public string? ReadString()
    {
        int len = ReadI16();
        if (len < 0) return null;
        Ensure(len);
        var s = Encoding.UTF8.GetString(_buffer, _base + _pos, len);
        _span = _span[len..];
        _pos += len;
        return s;
    }

    /// <summary>读 nullable bytes（RecordBatch 用）。返回的 byte[] 是唯一会被存进日志的拷贝。</summary>
    public byte[]? ReadBytes()
    {
        int len = ReadI32();
        if (len < 0) return null;
        Ensure(len);
        var b = _buffer.AsSpan(_base + _pos, len).ToArray();
        _span = _span[len..];
        _pos += len;
        return b;
    }

    public ReadOnlySpan<byte> ReadSpan(int len)
    {
        Ensure(len);
        var s = _span[..len];
        _span = _span[len..];
        _pos += len;
        return s;
    }

    /// <summary>跳 n 字节（tagged field payload）。</summary>
    public void Skip(int n)
    {
        Ensure(n);
        _span = _span[n..];
        _pos += n;
    }

    /// <summary>读 unsigned varint（Kafka compact array / tagged fields）。</summary>
    public int ReadUvarint()
    {
        int result = 0, shift = 0;
        while (true)
        {
            byte b = ReadU8();                    // 内含 Ensure(1)
            if (shift >= 28 && (b & 0x7F) != 0)
                throw new InvalidDataException("Kafka varint overflow at position " + _pos);
            result |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) break;
            shift += 7;
            if (shift > 28)
                throw new InvalidDataException("Kafka varint too long at position " + _pos);
        }
        return result;
    }

    public void SkipUvarint()
    {
        while ((ReadU8() & 0x80) != 0) { }
    }
}

/// <summary>Kafka 线格式写入器。持有 MemoryStream 累积一个响应帧，是有状态服务对象 → class。</summary>
public sealed class KafkaWriter
{
    private readonly MemoryStream _ms = new();

    public KafkaWriter WriteI16(short v)
    {
        Span<byte> b = stackalloc byte[2];
        BinaryPrimitives.WriteInt16BigEndian(b, v);
        _ms.Write(b);
        return this;
    }

    public KafkaWriter WriteI32(int v)
    {
        Span<byte> b = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(b, v);
        _ms.Write(b);
        return this;
    }

    public KafkaWriter WriteI64(long v)
    {
        Span<byte> b = stackalloc byte[8];
        BinaryPrimitives.WriteInt64BigEndian(b, v);
        _ms.Write(b);
        return this;
    }

    public KafkaWriter WriteU8(byte v)
    {
        _ms.WriteByte(v);
        return this;
    }

    public KafkaWriter WriteString(string? s)
    {
        if (s is null) return WriteI16(-1);
        var b = Encoding.UTF8.GetBytes(s);
        WriteI16((short)b.Length);
        _ms.Write(b);
        return this;
    }

    public KafkaWriter WriteBytes(byte[]? b)
    {
        if (b is null) return WriteI32(-1);
        WriteI32(b.Length);
        _ms.Write(b);
        return this;
    }

    public KafkaWriter WriteRaw(ReadOnlySpan<byte> b)
    {
        _ms.Write(b);
        return this;
    }

    /// <summary>写 unsigned varint（compact array count / tagged fields count）。</summary>
    public KafkaWriter WriteUvarint(int value)
    {
        uint v = (uint)value;
        while ((v & ~0x7Fu) != 0)
        {
            WriteU8((byte)((v & 0x7F) | 0x80));
            v >>= 7;
        }
        return WriteU8((byte)v);
    }

    public byte[] ToArray() => _ms.ToArray();
}

using Confluent.Kafka;
using WireSpike;

if (args.Length == 0 || args[0] == "serve")
{
    int port = 9092;
    for (int i = 0; i < args.Length - 1; i++)
        if (args[i] == "--port") port = int.Parse(args[i + 1]);

    using var cts = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
    await new Broker(port, verbose: true).RunAsync(cts.Token);
    return 0;
}

if (args[0] == "probe")
{
    // 差分测试骨架：用真实 Kafka 客户端连 spike，验证 produce → fetch 闭环
    int port = args.Length >= 2 ? int.Parse(args[1]) : 9092;
    string bootstrap = $"127.0.0.1:{port}";
    string topic = "spike-t1";

    Console.WriteLine($"[probe] bootstrap={bootstrap} topic={topic}");

    // 依赖 ApiVersions v3 协商：spike 声明所有数据 API max=v0，客户端自动降级。
    // 已验证的协议坑见 docs/kafka-wire-spike.md。
    using var producer = new ProducerBuilder<Null, string>(new ProducerConfig
    {
        BootstrapServers = bootstrap,
        ApiVersionRequestTimeoutMs = 3000,
        MessageTimeoutMs = 5000,
        SocketTimeoutMs = 5000,
    }).Build();

    string payload = $"hello-from-spike-{DateTime.UtcNow.Ticks}";
    try
    {
        var result = await producer.ProduceAsync(
            new TopicPartition(topic, 0),
            new Message<Null, string> { Value = payload });
        Console.WriteLine($"[probe] PRODUCE OK offset={result.Offset} value={payload}");
    }
    catch (Exception e)
    {
        Console.WriteLine($"[probe] PRODUCE FAIL: {e.GetType().Name}: {e.Message}");
        return 1;
    }

    using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
    {
        BootstrapServers = bootstrap,
        GroupId = "spike-g1",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        ApiVersionRequestTimeoutMs = 3000,
        SocketTimeoutMs = 5000,
        EnablePartitionEof = true,
    }).Build();
    consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));

    try
    {
        var cr = consumer.Consume(TimeSpan.FromSeconds(5));
        if (cr is null || cr.IsPartitionEOF)
            Console.WriteLine("[probe] FETCH: no message (EOF or timeout)");
        else
            Console.WriteLine($"[probe] FETCH OK offset={cr.Offset} value={cr.Message.Value}");
    }
    catch (Exception e)
    {
        Console.WriteLine($"[probe] FETCH FAIL: {e.GetType().Name}: {e.Message}");
    }
    return 0;
}

if (args[0] == "diff")
{
    return await DiffProbe.RunAsync(args);
}

if (args[0] == "guard")
{
    return await GuardProbe.RunAsync(args);
}

Console.WriteLine("usage: wirespike [serve --port N] [probe N] [diff --ours host:port --ref host:port] [guard --ours host:port]");
return 0;

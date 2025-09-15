using System.Collections.Concurrent;
using System.Threading.Channels;
using Confluent.Kafka;

var builder = WebApplication.CreateBuilder(args);

var kafkaCfg = builder.Configuration.GetSection("Kafka");
var bootstrap = kafkaCfg["BootstrapServers"] ?? "localhost:29092";
var topic = kafkaCfg["Topic"] ?? "events";
var groupId = kafkaCfg["GroupId"] ?? "notify-api";

var sseHub = new SseHub();
builder.Services.AddSingleton(sseHub);

// Producer
builder.Services.AddSingleton(sp =>
{
    var producerConfig = new ProducerConfig
    {
        BootstrapServers = bootstrap,
        Acks = Acks.All,
        EnableIdempotence = true
    };
    return new ProducerBuilder<string, string>(producerConfig).Build();
});

// Consumer en background
builder.Services.AddHostedService(sp =>
{
    var hub = sp.GetRequiredService<SseHub>();
    var logger = sp.GetRequiredService<ILogger<KafkaConsumerService>>();
    return new KafkaConsumerService(logger, hub, new ConsumerConfig
    {
        BootstrapServers = bootstrap,
        GroupId = groupId,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = true
    }, topic);
});

var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

// Publicar a Kafka
app.MapPost("/api/events", async (EventIn body, IProducer<string, string> producer) =>
{
    var msg = new Message<string, string>
    {
        Key = body.Type ?? "default",
        Value = body.Payload ?? ""
    };
    var dr = await producer.ProduceAsync(topic, msg);
    return Results.Ok(new { status = "enqueued", partition = dr.Partition.Value, offset = dr.Offset.Value });
});

// Stream SSE
app.MapGet("/sse/stream", async (HttpContext ctx) =>
{
    ctx.Response.Headers.CacheControl = "no-cache";
    ctx.Response.Headers.Connection = "keep-alive";
    ctx.Response.ContentType = "text/event-stream";

    var sub = sseHub.Subscribe();

    await foreach (var evt in sub.ReadAllAsync(ctx.RequestAborted))
    {
        await ctx.Response.WriteAsync($"data: {evt}\n\n", ctx.RequestAborted);
        await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
    }
});

app.Run();

record EventIn(string? Type, string? Payload);

class SseHub
{
    private readonly ConcurrentDictionary<Guid, Channel<string>> _subs = new();

    public ChannelReader<string> Subscribe()
    {
        var ch = Channel.CreateUnbounded<string>();
        var id = Guid.NewGuid();
        _subs[id] = ch;

        _ = Task.Run(async () =>
        {
            try { await ch.Reader.Completion; } catch { }
            _subs.TryRemove(id, out _);
        });

        return ch.Reader;
    }

    public void Broadcast(string payload)
    {
        foreach (var (_, ch) in _subs)
        {
            if (!ch.Writer.TryWrite(payload))
                _ = ch.Writer.WriteAsync(payload);
        }
    }
}

class KafkaConsumerService : BackgroundService
{
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly SseHub _hub;
    private readonly ConsumerConfig _config;
    private readonly string _topic;

    public KafkaConsumerService(ILogger<KafkaConsumerService> logger, SseHub hub, ConsumerConfig config, string topic)
    {
        _logger = logger;
        _hub = hub;
        _config = config;
        _topic = topic;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() =>
        {
            using var consumer = new ConsumerBuilder<string, string>(_config).Build();
            consumer.Subscribe(_topic);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var cr = consumer.Consume(stoppingToken);
                        var val = cr.Message.Value ?? string.Empty;
                        _hub.Broadcast(val);
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogWarning(ex, "Error consumiendo Kafka");
                    }
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                try { consumer.Close(); } catch { }
            }
        }, stoppingToken);
}

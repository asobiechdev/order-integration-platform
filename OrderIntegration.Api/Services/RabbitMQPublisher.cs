using RabbitMQ.Client;
using System.Text;
using System.Text.Json;

namespace OrderIntegration.Api.Services;

public interface IRabbitMQPublisher
{
    Task PublishOrderAsync(OrderIntegration.Shared.OrderMessage message);
}

public class RabbitMQPublisher : IRabbitMQPublisher, IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;
    private readonly ILogger<RabbitMQPublisher> _logger;

    public const string ExchangeName = "orders.exchange";
    public const string RoutingKey = "order.created";

    public RabbitMQPublisher(IConfiguration configuration, ILogger<RabbitMQPublisher> logger)
    {
        _logger = logger;

        var factory = new ConnectionFactory
        {
            HostName = configuration["RabbitMQ:HostName"] ?? "localhost",
            Port = int.Parse(configuration["RabbitMQ:Port"] ?? "5672"),
            UserName = configuration["RabbitMQ:UserName"] ?? "guest",
            Password = configuration["RabbitMQ:Password"] ?? "guest"
        };

        _connection = factory.CreateConnectionAsync().Result;
        _channel = _connection.CreateChannelAsync().Result;

        _channel.ExchangeDeclareAsync(
            exchange: ExchangeName,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false).Wait();

        _logger.LogInformation("RabbitMQ publisher connected and exchange declared");
    }

    public async Task PublishOrderAsync(OrderIntegration.Shared.OrderMessage message)
    {
        var json = JsonSerializer.Serialize(message);
        var body = Encoding.UTF8.GetBytes(json);

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            CorrelationId = message.CorrelationId
        };

        await _channel.BasicPublishAsync(
            exchange: ExchangeName,
            routingKey: RoutingKey,
            mandatory: false,
            basicProperties: properties,
            body: body);

        _logger.LogInformation($"Order published: {message.OrderId} (CorrelationId: {message.CorrelationId})");
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.CloseAsync();
        await _connection.CloseAsync();
    }
}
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
    private IConnection? _connection;
    private IChannel? _channel;
    private readonly ILogger<RabbitMQPublisher> _logger;
    private readonly bool _isAvailable;

    public const string ExchangeName = "orders.exchange";
    public const string RoutingKey = "order.created";

    public RabbitMQPublisher(IConfiguration configuration, ILogger<RabbitMQPublisher> logger)
    {
        _logger = logger;

        try
        {
            var factory = new ConnectionFactory
            {
                HostName = configuration["RabbitMQ:HostName"] ?? "localhost",
                Port = int.Parse(configuration["RabbitMQ:Port"] ?? "5672"),
                UserName = configuration["RabbitMQ:UserName"] ?? "guest",
                Password = configuration["RabbitMQ:Password"] ?? "guest",
                RequestedConnectionTimeout = TimeSpan.FromSeconds(5)
            };

            _connection = factory.CreateConnectionAsync().Result;
            _channel = _connection.CreateChannelAsync().Result;

            _channel.ExchangeDeclareAsync(
                exchange: ExchangeName,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false).Wait();

            _isAvailable = true;
            _logger.LogInformation("RabbitMQ publisher connected and exchange declared");
        }
        catch (Exception ex)
        {
            // Graceful degradation: jeśli RabbitMQ jest niedostępny (np. lokalny broker
            // niedostępny z chmury), API dalej działa - zamówienia zapisują się do SQL,
            // tylko bez publikacji do kolejki. W produkcji to byłby kandydat na Service Bus.
            _isAvailable = false;
            _logger.LogWarning($"RabbitMQ unavailable at startup, publisher disabled: {ex.Message}");
        }
    }

    public async Task PublishOrderAsync(OrderIntegration.Shared.OrderMessage message)
    {
        if (!_isAvailable || _channel == null)
        {
            _logger.LogWarning($"Skipping publish for order {message.OrderId} - RabbitMQ not available");
            return;
        }

        try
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
        catch (Exception ex)
        {
            _logger.LogWarning($"Failed to publish order {message.OrderId}: {ex.Message}");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null) await _channel.CloseAsync();
        if (_connection != null) await _connection.CloseAsync();
    }
}
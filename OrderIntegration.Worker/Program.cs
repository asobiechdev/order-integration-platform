using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.FileProviders;
using OrderIntegration.Shared;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

// ===== KONFIGURACJA =====
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false)
    .Build();

var connectionString = configuration.GetConnectionString("OrderDb");

var dbOptions = new DbContextOptionsBuilder<OrderDbContext>()
    .UseSqlServer(connectionString)
    .Options;

// ===== RABBITMQ SETUP =====
const string ExchangeName = "orders.exchange";
const string QueueName = "orders.queue";
const string RoutingKey = "order.created";
const string DeadLetterExchange = "orders.dlx";
const string DeadLetterQueue = "orders.deadletter";
const int MaxRetries = 3;

var factory = new ConnectionFactory
{
    HostName = configuration["RabbitMQ:HostName"] ?? "localhost",
    Port = int.Parse(configuration["RabbitMQ:Port"] ?? "5672"),
    UserName = configuration["RabbitMQ:UserName"] ?? "guest",
    Password = configuration["RabbitMQ:Password"] ?? "guest"
};

var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

Console.WriteLine("Worker connected to RabbitMQ");

// ===== DEAD LETTER EXCHANGE/QUEUE =====
await channel.ExchangeDeclareAsync(
    exchange: DeadLetterExchange,
    type: ExchangeType.Direct,
    durable: true,
    autoDelete: false);

await channel.QueueDeclareAsync(
    queue: DeadLetterQueue,
    durable: true,
    exclusive: false,
    autoDelete: false);

await channel.QueueBindAsync(
    queue: DeadLetterQueue,
    exchange: DeadLetterExchange,
    routingKey: "order.deadletter");

Console.WriteLine("Dead-letter exchange/queue configured");

// ===== MAIN EXCHANGE/QUEUE =====
await channel.ExchangeDeclareAsync(
    exchange: ExchangeName,
    type: ExchangeType.Direct,
    durable: true,
    autoDelete: false);

// Queue z dead-letter routing — jeśli wiadomość zostanie odrzucona (nack bez requeue),
// RabbitMQ automatycznie wyśle ją do DLX
var queueArgs = new Dictionary<string, object?>
{
    { "x-dead-letter-exchange", DeadLetterExchange },
    { "x-dead-letter-routing-key", "order.deadletter" }
};

await channel.QueueDeclareAsync(
    queue: QueueName,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: queueArgs);

await channel.QueueBindAsync(
    queue: QueueName,
    exchange: ExchangeName,
    routingKey: RoutingKey);

Console.WriteLine("Main exchange/queue configured with DLX routing");

// ===== MOCK ZEWNĘTRZNEGO SYSTEMU =====
// Symuluje wywołanie zewnętrznego API - czasem się udaje, czasem nie (testowanie retry)
static async Task<bool> CallExternalSystemMockAsync(OrderMessage order)
{
    await Task.Delay(500); // symulacja czasu odpowiedzi sieci

    // 40% szans na porażkę - do testowania retry logiki
    var random = new Random();
    var success = random.Next(100) >= 40;

    Console.WriteLine($"  External system call: {(success ? "SUCCESS" : "FAILED")}");
    return success;
}

// ===== GŁÓWNA LOGIKA PRZETWARZANIA WIADOMOŚCI =====
async Task ProcessMessageAsync(OrderMessage orderMessage, ulong deliveryTag, int retryAttempt)
{
    Console.WriteLine($"\n[{DateTime.UtcNow:HH:mm:ss}] Processing order {orderMessage.OrderId} (attempt {retryAttempt + 1}/{MaxRetries + 1}, CorrelationId: {orderMessage.CorrelationId})");

    using var db = new OrderDbContext(dbOptions);

    var order = await db.Orders.FindAsync(orderMessage.OrderId);
    if (order == null)
    {
        Console.WriteLine($"  Order {orderMessage.OrderId} not found in DB. Acknowledging and discarding.");
        await channel.BasicAckAsync(deliveryTag, false);
        return;
    }

    // ===== IDEMPOTENCJA =====
    // Jeśli zamówienie już jest Completed albo DeadLettered - nie przetwarzaj drugi raz
    if (order.Status == OrderStatus.Completed || order.Status == OrderStatus.DeadLettered)
    {
        Console.WriteLine($"  Order already in final state ({order.Status}). Skipping (idempotency check).");
        await channel.BasicAckAsync(deliveryTag, false);
        return;
    }

    // Aktualizuj status na Processing
    order.Status = OrderStatus.Processing;
    await db.SaveChangesAsync();

    // Wywołaj mock zewnętrznego systemu
    var success = await CallExternalSystemMockAsync(orderMessage);

    if (success)
    {
        order.Status = OrderStatus.Completed;
        order.ProcessedAt = DateTime.UtcNow;
        order.ErrorMessage = null;
        await db.SaveChangesAsync();

        Console.WriteLine($"  Order {orderMessage.OrderId} COMPLETED");
        await channel.BasicAckAsync(deliveryTag, false);
    }
    else
    {
        order.RetryCount = retryAttempt + 1;

        if (retryAttempt < MaxRetries)
        {
            order.Status = OrderStatus.Pending;
            order.ErrorMessage = $"Attempt {retryAttempt + 1} failed, will retry";
            await db.SaveChangesAsync();

            // Backoff: czekaj coraz dłużej między próbami (exponential backoff)
            var backoffSeconds = Math.Pow(2, retryAttempt); // 1s, 2s, 4s...
            Console.WriteLine($"  Retry {retryAttempt + 1}/{MaxRetries} - waiting {backoffSeconds}s before requeue");
            await Task.Delay(TimeSpan.FromSeconds(backoffSeconds));

            // Nack z requeue=true -> wiadomość wraca do kolejki
            await channel.BasicNackAsync(deliveryTag, false, requeue: true);
        }
        else
        {
            order.Status = OrderStatus.DeadLettered;
            order.ErrorMessage = $"Failed after {MaxRetries} retries";
            await db.SaveChangesAsync();

            Console.WriteLine($"  Order {orderMessage.OrderId} DEAD-LETTERED after {MaxRetries} retries");

            // Nack z requeue=false -> RabbitMQ automatycznie wysyła do DLX
            await channel.BasicNackAsync(deliveryTag, false, requeue: false);
        }
    }
}


// ===== TRACKING LICZBY PRÓB =====
// RabbitMQ nie śledzi tego natywnie w prosty sposób dla nas, więc liczymy w pamięci
// (klucz: OrderId, wartość: ile razy widzieliśmy tę wiadomość)
var retryTracker = new Dictionary<Guid, int>();

// ===== CONSUMER =====
var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (model, ea) =>
{
    var body = ea.Body.ToArray();
    var json = Encoding.UTF8.GetString(body);

    try
    {
        var orderMessage = JsonSerializer.Deserialize<OrderMessage>(json);
        if (orderMessage == null)
        {
            Console.WriteLine("Failed to deserialize message. Acknowledging to discard.");
            await channel.BasicAckAsync(ea.DeliveryTag, false);
            return;
        }

        // Zlicz próby dla tego OrderId
        retryTracker.TryGetValue(orderMessage.OrderId, out var attempts);
        retryTracker[orderMessage.OrderId] = attempts + 1;

        await ProcessMessageAsync(orderMessage, ea.DeliveryTag, attempts);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Unexpected error processing message: {ex.Message}");
        await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: false);
    }
};

// prefetchCount=1 -> Worker przetwarza jedną wiadomość na raz (łatwiej debugować)
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

await channel.BasicConsumeAsync(
    queue: QueueName,
    autoAck: false,
    consumerTag: "order-consumer",
    noLocal: false,
    exclusive: false,
    arguments: null,
    consumer: consumer);

Console.WriteLine("\n=== Worker is running. Waiting for orders... ===");
Console.WriteLine("Press Enter to stop.\n");
Console.ReadLine();

await channel.CloseAsync();
await connection.CloseAsync();
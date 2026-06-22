using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using OrderIntegration.Api.Services;
using OrderIntegration.Shared;

namespace OrderIntegration.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{
    private readonly OrderDbContext _db;
    private readonly IRabbitMQPublisher _publisher;
    private readonly ILogger<OrdersController> _logger;

    public OrdersController(OrderDbContext db, IRabbitMQPublisher publisher, ILogger<OrdersController> logger)
    {
        _db = db;
        _publisher = publisher;
        _logger = logger;
    }

    public class CreateOrderRequest
    {
        public string CustomerName { get; set; } = string.Empty;
        public string ProductName { get; set; } = string.Empty;
        public int Quantity { get; set; }
        public decimal TotalPrice { get; set; }
    }

    /// <summary>
    /// Create a new order. Saves to SQL as "Pending", then publishes to RabbitMQ for async processing.
    /// </summary>
    [HttpPost]
    public async Task<ActionResult<Order>> CreateOrder([FromBody] CreateOrderRequest request)
    {
        var order = new Order
        {
            CustomerName = request.CustomerName,
            ProductName = request.ProductName,
            Quantity = request.Quantity,
            TotalPrice = request.TotalPrice,
            Status = OrderStatus.Pending
        };

        _db.Orders.Add(order);
        await _db.SaveChangesAsync();

        var message = new OrderMessage
        {
            OrderId = order.Id,
            CustomerName = order.CustomerName,
            ProductName = order.ProductName,
            Quantity = order.Quantity,
            TotalPrice = order.TotalPrice
        };

        await _publisher.PublishOrderAsync(message);

        _logger.LogInformation($"Order created: {order.Id}");

        return CreatedAtAction(nameof(GetOrder), new { id = order.Id }, order);
    }

    /// <summary>
    /// Get order status by ID.
    /// </summary>
    [HttpGet("{id}")]
    public async Task<ActionResult<Order>> GetOrder(Guid id)
    {
        var order = await _db.Orders.FindAsync(id);
        if (order == null)
            return NotFound(new { error = "Order not found" });

        return Ok(order);
    }

    /// <summary>
    /// Get all orders (most recent first).
    /// </summary>
    [HttpGet]
    public async Task<ActionResult<List<Order>>> GetAllOrders()
    {
        var orders = await _db.Orders.OrderByDescending(o => o.CreatedAt).ToListAsync();
        return Ok(orders);
    }
}
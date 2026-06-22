namespace OrderIntegration.Shared;

public class OrderMessage
{
    public Guid OrderId { get; set; }
    public string CorrelationId { get; set; } = Guid.NewGuid().ToString();
    public string CustomerName { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal TotalPrice { get; set; }
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
}
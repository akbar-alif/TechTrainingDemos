using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace RabbitMqDemo;

/// <summary>
/// Direct Exchange: Routes messages to queues based on exact routing key match
/// Use Case: Point-to-point messaging, specific service routing
/// Banking Example: Route payment requests to specific payment processors
/// </summary>
public static class DirectExchangeDemo
{
    private const string ExchangeName = "banking.direct.exchange";

    public static void RunDemo()
    {
        Console.WriteLine("=== DIRECT EXCHANGE DEMO ===");
        Console.WriteLine("Direct Exchange routes messages based on exact routing key matches");
        Console.WriteLine("Banking Use Case: Route payment requests to specific processors\n");

        while (true)
        {
            Console.WriteLine("Choose an option:");
            Console.WriteLine("1. Setup queues and send messages (Producer)");
            Console.WriteLine("2. Start consumers to process waiting messages");
            Console.WriteLine("3. Send more messages");
            Console.WriteLine("0. Back to main menu");
            Console.Write("Your choice: ");

            var choice = Console.ReadLine();

            switch (choice)
            {
                case "1":
                    SetupAndSendMessages();
                    break;
                case "2":
                    StartConsumers();
                    break;
                case "3":
                    SendMoreMessages();
                    break;
                case "0":
                    return;
                default:
                    Console.WriteLine("Invalid choice. Please try again.\n");
                    break;
            }
        }
    }

    private static void SetupAndSendMessages()
    {
        Console.WriteLine("\n=== SETTING UP QUEUES AND SENDING MESSAGES ===");
        
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Declare exchange
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Direct, durable: true);

        // Declare queues (but don't start consumers yet)
        var queues = new[]
        {
            new { QueueName = "queue.visa.payments", RoutingKey = "visa.payments", Service = "Visa Payment Processor" },
            new { QueueName = "queue.mastercard.payments", RoutingKey = "mastercard.payments", Service = "MasterCard Payment Processor" },
            new { QueueName = "queue.domestic.transfers", RoutingKey = "domestic.transfers", Service = "Domestic Transfer Service" }
        };

        foreach (var queue in queues)
        {
            channel.QueueDeclare(queue: queue.QueueName, durable: true, exclusive: false, autoDelete: false);
            channel.QueueBind(queue: queue.QueueName, exchange: ExchangeName, routingKey: queue.RoutingKey);
            Console.WriteLine($"[SETUP] Queue '{queue.QueueName}' bound to routing key '{queue.RoutingKey}'");
        }

        Console.WriteLine("\n=== SENDING MESSAGES ===");
        SendPaymentMessages();

        // Show queue stats
        Console.WriteLine("\n=== QUEUE STATUS ===");
        foreach (var queue in queues)
        {
            var result = channel.QueueDeclarePassive(queue.QueueName);
            Console.WriteLine($"[QUEUE] {queue.QueueName}: {result.MessageCount} messages waiting");
        }

        Console.WriteLine("\nMessages are now waiting in queues. Use option 2 to start consumers.\n");
    }

    private static void StartConsumers()
    {
        Console.WriteLine("\n=== STARTING CONSUMERS ===");
        Console.WriteLine("Starting background consumers to process waiting messages...\n");

        // Start consumers in background tasks
        var consumerTasks = new[]
        {
            Task.Run(() => StartConsumer("visa.payments", "Visa Payment Processor")),
            Task.Run(() => StartConsumer("mastercard.payments", "MasterCard Payment Processor")),
            Task.Run(() => StartConsumer("domestic.transfers", "Domestic Transfer Service"))
        };

        Console.WriteLine("Consumers are now running. Watch them process the waiting messages!");
        Console.WriteLine("Press any key to stop consumers and return to menu...");
        Console.ReadKey();

        Console.WriteLine("\nStopping consumers...\n");
        // Note: In a real application, you'd have a proper cancellation mechanism
    }

    private static void SendMoreMessages()
    {
        Console.WriteLine("\n=== SENDING ADDITIONAL MESSAGES ===");
        SendPaymentMessages();
        Console.WriteLine("Additional messages sent!\n");
    }

    private static void SendPaymentMessages()
    {
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Ensure exchange exists
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Direct, durable: true);

        var messages = new[]
        {
            new { RoutingKey = "visa.payments", Message = "Process Visa payment: $1,500 from Account 12345" },
            new { RoutingKey = "mastercard.payments", Message = "Process MasterCard payment: $890 from Account 67890" },
            new { RoutingKey = "domestic.transfers", Message = "Transfer $2,000 from Account A to Account B" },
            new { RoutingKey = "visa.payments", Message = "Process Visa payment: $350 from Account 11111" },
            new { RoutingKey = "unknown.service", Message = "This message will not be delivered to any queue" }
        };

        foreach (var msg in messages)
        {
            var body = Encoding.UTF8.GetBytes(msg.Message);
            
            channel.BasicPublish(
                exchange: ExchangeName,
                routingKey: msg.RoutingKey,
                basicProperties: null,
                body: body
            );

            Console.WriteLine($"[SENT] Routing Key: {msg.RoutingKey} -> {msg.Message}");
            Thread.Sleep(300);
        }
    }

    private static void StartConsumer(string routingKey, string serviceName)
    {
        try
        {
            using var connection = ConnectionHelper.CreateConnection();
            using var channel = connection.CreateModel();

            // Declare exchange (idempotent)
            channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Direct, durable: true);

            // Declare queue with unique name
            var queueName = $"queue.{routingKey}";
            channel.QueueDeclare(queue: queueName, durable: true, exclusive: false, autoDelete: false);

            // Bind queue to exchange with specific routing key
            channel.QueueBind(queue: queueName, exchange: ExchangeName, routingKey: routingKey);

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                Console.WriteLine($"[{serviceName}] ✅ Processed: {message}");
                
                // Simulate processing time
                Thread.Sleep(1000);
                
                // Acknowledge message
                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);
            Console.WriteLine($"[{serviceName}] 🔄 Ready to process messages from '{routingKey}'");

            // Keep consumer alive
            while (true)
            {
                Thread.Sleep(1000);
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[{serviceName}] ❌ Error: {ex.Message}");
        }
    }
}

using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace RabbitMqDemo;

/// <summary>
/// Headers Exchange: Routes messages based on message headers instead of routing key
/// Use Case: Complex routing logic, metadata-based routing
/// Banking Example: Route transactions based on multiple criteria (customer type, amount, region, risk level)
/// </summary>
public static class HeadersExchangeDemo
{
    private const string ExchangeName = "banking.headers.exchange";

    // Define header-based routing configurations
    private static readonly List<HeaderBinding> HeaderBindings = new()
    {
        new HeaderBinding("VIP Customer Service", "queue.vip.service",
            new Dictionary<string, object> { {"customer-type", "vip"} }, "all"),
        
        new HeaderBinding("High Value Transaction Monitor", "queue.high.value.monitor",
            new Dictionary<string, object> { {"amount-category", "high"} }, "all"),
        
        new HeaderBinding("US Compliance Service", "queue.us.compliance",
            new Dictionary<string, object> { {"region", "us"}, {"compliance-required", "true"} }, "all"),
        
        new HeaderBinding("Priority Transaction Processor", "queue.priority.processor",
            new Dictionary<string, object> { {"priority", "urgent"}, {"customer-type", "vip"} }, "any"),
        
        new HeaderBinding("Risk Assessment Service", "queue.risk.assessment",
            new Dictionary<string, object> { {"risk-level", "high"}, {"amount-category", "high"} }, "any"),
        
        new HeaderBinding("EU Regulatory Reporting", "queue.eu.regulatory",
            new Dictionary<string, object> { {"region", "eu"}, {"amount-category", "high"}, {"compliance-required", "true"} }, "all")
    };

    public static void RunDemo()
    {
        Console.WriteLine("=== HEADERS EXCHANGE DEMO ===");
        Console.WriteLine("Headers Exchange routes messages based on message headers");
        Console.WriteLine("Banking Use Case: Route transactions based on multiple criteria");
        Console.WriteLine("Supports 'all' (AND logic) and 'any' (OR logic) matching\n");

        while (true)
        {
            Console.WriteLine("Choose an option:");
            Console.WriteLine("1. Setup queues and send messages (Producer)");
            Console.WriteLine("2. Start consumers to process waiting messages");
            Console.WriteLine("3. Send more messages");
            Console.WriteLine("4. Show headers exchange info");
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
                case "4":
                    ShowHeadersExchangeInfo();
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
        Console.WriteLine("\n=== SETTING UP HEADERS EXCHANGE AND QUEUES ===");
        
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Declare exchange
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Headers, durable: true);

        // Setup queues with header-based bindings
        foreach (var binding in HeaderBindings)
        {
            channel.QueueDeclare(queue: binding.QueueName, durable: true, exclusive: false, autoDelete: false);
            
            // Create binding arguments with headers and x-match type
            var bindingArguments = new Dictionary<string, object>(binding.Headers)
            {
                {"x-match", binding.MatchType} // "all" = AND logic, "any" = OR logic
            };
            
            channel.QueueBind(queue: binding.QueueName, exchange: ExchangeName, routingKey: "", arguments: bindingArguments);
            
            var headersText = string.Join(", ", binding.Headers.Select(h => $"{h.Key}={h.Value}"));
            Console.WriteLine($"[SETUP] Queue '{binding.QueueName}' bound with headers ({binding.MatchType} match): {headersText}");
        }

        Console.WriteLine("\n=== SENDING TRANSACTION MESSAGES WITH HEADERS ===");
        SendTransactionMessages();

        // Show queue stats
        Console.WriteLine("\n=== QUEUE STATUS ===");
        foreach (var binding in HeaderBindings)
        {
            var result = channel.QueueDeclarePassive(binding.QueueName);
            Console.WriteLine($"[QUEUE] {binding.QueueName}: {result.MessageCount} messages waiting");
        }

        Console.WriteLine("\nMessages are now waiting in queues based on header matching. Use option 2 to start consumers.\n");
    }

    private static void StartConsumers()
    {
        Console.WriteLine("\n=== STARTING HEADERS CONSUMERS ===");
        Console.WriteLine("Starting background consumers with different header criteria...\n");

        // Start consumers for all header-based services
        var consumerTasks = new List<Task>();
        foreach (var binding in HeaderBindings)
        {
            consumerTasks.Add(Task.Run(() => StartConsumer(binding)));
        }

        Console.WriteLine("Headers consumers are now running. Watch them process messages based on header criteria!");
        Console.WriteLine("Press any key to stop consumers and return to menu...");
        Console.ReadKey();

        Console.WriteLine("\nStopping consumers...\n");
    }

    private static void SendMoreMessages()
    {
        Console.WriteLine("\n=== SENDING ADDITIONAL TRANSACTION MESSAGES ===");
        SendTransactionMessages();
        Console.WriteLine("Additional messages sent!\n");
    }

    private static void SendTransactionMessages()
    {
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Ensure exchange exists
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Headers, durable: true);

        var transactions = new[]
        {
            new {
                Message = "💰 Wire transfer $100,000 - VIP Customer John Doe",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "vip"},
                    {"amount-category", "high"},
                    {"region", "us"},
                    {"priority", "urgent"},
                    {"compliance-required", "true"},
                    {"risk-level", "medium"}
                }
            },
            new {
                Message = "🏧 ATM withdrawal $500 - Regular Customer Jane Smith",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "regular"},
                    {"amount-category", "low"},
                    {"region", "us"},
                    {"priority", "normal"},
                    {"compliance-required", "false"},
                    {"risk-level", "low"}
                }
            },
            new {
                Message = "🌍 International transfer €50,000 - Premium Customer",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "premium"},
                    {"amount-category", "high"},
                    {"region", "eu"},
                    {"priority", "urgent"},
                    {"compliance-required", "true"},
                    {"risk-level", "high"}
                }
            },
            new {
                Message = "💳 Credit card payment $2,500 - VIP Customer",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "vip"},
                    {"amount-category", "medium"},
                    {"region", "asia"},
                    {"priority", "normal"},
                    {"compliance-required", "false"},
                    {"risk-level", "low"}
                }
            },
            new {
                Message = "🚨 Suspicious transaction $75,000 - Regular Customer",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "regular"},
                    {"amount-category", "high"},
                    {"region", "us"},
                    {"priority", "urgent"},
                    {"compliance-required", "true"},
                    {"risk-level", "high"}
                }
            },
            new {
                Message = "💶 EU corporate transfer €25,000 - Business Customer",
                Headers = new Dictionary<string, object>
                {
                    {"customer-type", "business"},
                    {"amount-category", "high"},
                    {"region", "eu"},
                    {"priority", "normal"},
                    {"compliance-required", "true"},
                    {"risk-level", "medium"}
                }
            }
        };

        foreach (var transaction in transactions)
        {
            var body = Encoding.UTF8.GetBytes(transaction.Message);
            var properties = channel.CreateBasicProperties();
            properties.Headers = transaction.Headers;
            
            channel.BasicPublish(
                exchange: ExchangeName,
                routingKey: "", // Ignored in headers exchange
                basicProperties: properties,
                body: body
            );

            Console.WriteLine($"[SENT] {transaction.Message}");
            var headersText = string.Join(", ", transaction.Headers.Select(h => $"{h.Key}={h.Value}"));
            Console.WriteLine($"       Headers: {headersText}");
            Thread.Sleep(700);
        }
    }

    private static void StartConsumer(HeaderBinding binding)
    {
        try
        {
            using var connection = ConnectionHelper.CreateConnection();
            using var channel = connection.CreateModel();

            // Declare exchange (idempotent)
            channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Headers, durable: true);

            // Use the queue name from binding
            channel.QueueDeclare(queue: binding.QueueName, durable: true, exclusive: false, autoDelete: false);

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                var headers = ea.BasicProperties.Headers ?? new Dictionary<string, object>();
                
                Console.WriteLine($"[{binding.ServiceName}] ✅ Received: {message}");
                
                // Show which headers matched
                var messageHeaders = headers.Where(h => h.Key != "x-match")
                    .Select(h => $"{h.Key}={Encoding.UTF8.GetString((byte[])h.Value)}")
                    .ToList();
                
                if (messageHeaders.Any())
                {
                    Console.WriteLine($"       Message Headers: {string.Join(", ", messageHeaders)}");
                }
                
                // Simulate processing time
                Thread.Sleep(900);
                
                // Acknowledge message
                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: binding.QueueName, autoAck: false, consumer: consumer);
            
            var criteriaText = string.Join(", ", binding.Headers.Select(h => $"{h.Key}={h.Value}"));
            Console.WriteLine($"[{binding.ServiceName}] 🔄 Listening for headers ({binding.MatchType} match): {criteriaText}");

            // Keep consumer alive
            while (true)
            {
                Thread.Sleep(1000);
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[{binding.ServiceName}] ❌ Error: {ex.Message}");
        }
    }

    private static void ShowHeadersExchangeInfo()
    {
        Console.WriteLine("\n=== HEADERS EXCHANGE INFORMATION ===");
        Console.WriteLine();
        
        Console.WriteLine("🏷️ HEADERS EXCHANGE CHARACTERISTICS:");
        Console.WriteLine("   • Routing: Based on message headers (not routing key)");
        Console.WriteLine("   • Match Types: 'all' (AND logic) or 'any' (OR logic)");
        Console.WriteLine("   • Use Case: Complex multi-criteria routing");
        Console.WriteLine("   • Most Flexible: Can implement any routing logic");
        Console.WriteLine();
        
        Console.WriteLine("🏦 BANKING HEADERS SCENARIOS:");
        Console.WriteLine("   • Customer tier-based routing (VIP, Premium, Regular)");
        Console.WriteLine("   • Amount-based processing (High, Medium, Low)");
        Console.WriteLine("   • Regional compliance requirements");
        Console.WriteLine("   • Risk-based transaction handling");
        Console.WriteLine("   • Priority-based processing queues");
        Console.WriteLine();
        
        Console.WriteLine("📋 CONFIGURED ROUTING RULES:");
        foreach (var binding in HeaderBindings)
        {
            var headersText = string.Join(", ", binding.Headers.Select(h => $"{h.Key}={h.Value}"));
            Console.WriteLine($"   • {binding.ServiceName}");
            Console.WriteLine($"     Match: {binding.MatchType.ToUpper()} ({headersText})");
        }
        Console.WriteLine();
        
        Console.WriteLine("🔍 MATCH TYPES EXPLAINED:");
        Console.WriteLine("   • 'all' (AND): Message must have ALL specified headers with exact values");
        Console.WriteLine("   • 'any' (OR): Message needs ANY ONE of the specified headers with exact value");
        Console.WriteLine();
        
        Console.WriteLine("⚡ KEY ADVANTAGES:");
        Console.WriteLine("   • Most flexible routing mechanism");
        Console.WriteLine("   • Can combine multiple criteria");
        Console.WriteLine("   • Supports complex business logic");
        Console.WriteLine("   • Headers can carry additional metadata");
        Console.WriteLine("   • Perfect for enterprise routing scenarios");
        Console.WriteLine();
        
        Console.WriteLine("🔄 MESSAGE FLOW:");
        Console.WriteLine("   1. Publisher sets headers on message properties");
        Console.WriteLine("   2. Exchange evaluates headers against binding criteria");
        Console.WriteLine("   3. Message routed to queues where headers match");
        Console.WriteLine("   4. Multiple queues can match same message");
        Console.WriteLine("   5. Unmatched messages are discarded");
        Console.WriteLine();
        
        Console.WriteLine("Press any key to return...");
        Console.ReadKey();
        Console.WriteLine();
    }

    // Helper class to organize header binding configuration
    private class HeaderBinding
    {
        public string ServiceName { get; }
        public string QueueName { get; }
        public Dictionary<string, object> Headers { get; }
        public string MatchType { get; }

        public HeaderBinding(string serviceName, string queueName, Dictionary<string, object> headers, string matchType)
        {
            ServiceName = serviceName;
            QueueName = queueName;
            Headers = headers;
            MatchType = matchType;
        }
    }
}

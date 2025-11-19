using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace RabbitMqDemo;

/// <summary>
/// Topic Exchange: Routes messages based on wildcard patterns in routing keys
/// Use Case: Hierarchical routing, flexible message distribution
/// Banking Example: Route transaction alerts based on criteria (region.type.amount)
/// Wildcards: * (matches exactly one word), # (matches zero or more words)
/// </summary>
public static class TopicExchangeDemo
{
    private const string ExchangeName = "banking.topic.exchange";

    // Define consistent queue mappings
    private static readonly Dictionary<string, string> PatternToQueueMapping = new()
    {
        { "us.*.*", "queue.us.monitor" },
        { "*.withdrawal.*", "queue.withdrawal.monitor" },
        { "*.*.high", "queue.high.amount.alerts" },
        { "eu.#", "queue.eu.all" },
        { "#.fraud.#", "queue.fraud.detection" },
        { "us.*.high", "queue.compliance.us" }
    };

    private static readonly Dictionary<string, string> PatternToServiceMapping = new()
    {
        { "us.*.*", "US Regional Monitor" },
        { "*.withdrawal.*", "Global Withdrawal Monitor" },
        { "*.*.high", "High Amount Alert Service" },
        { "eu.#", "EU All Transactions Monitor" },
        { "#.fraud.#", "Fraud Detection System" },
        { "us.*.high", "US High-Value Compliance" }
    };

    public static void RunDemo()
    {
        Console.WriteLine("=== TOPIC EXCHANGE DEMO ===");
        Console.WriteLine("Topic Exchange routes messages based on wildcard patterns");
        Console.WriteLine("Banking Use Case: Route transaction alerts based on patterns");
        Console.WriteLine("Routing Key Pattern: {region}.{transaction_type}.{amount_range}");
        Console.WriteLine("Wildcards: * (one word), # (zero or more words)\n");

        while (true)
        {
            Console.WriteLine("Choose an option:");
            Console.WriteLine("1. Setup queues and send messages (Producer)");
            Console.WriteLine("2. Start consumers to process waiting messages");
            Console.WriteLine("3. Send more messages");
            Console.WriteLine("4. Show routing patterns info");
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
                    ShowRoutingPatternsInfo();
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
        Console.WriteLine("\n=== SETTING UP TOPIC EXCHANGE AND QUEUES ===");
        
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Declare exchange
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Topic, durable: true);

        // Setup queues using consistent naming
        foreach (var mapping in PatternToQueueMapping)
        {
            var pattern = mapping.Key;
            var queueName = mapping.Value;
            var service = PatternToServiceMapping[pattern];

            channel.QueueDeclare(queue: queueName, durable: true, exclusive: false, autoDelete: false);
            channel.QueueBind(queue: queueName, exchange: ExchangeName, routingKey: pattern);
            Console.WriteLine($"[SETUP] Queue '{queueName}' bound to pattern '{pattern}' ({service})");
        }

        Console.WriteLine("\n=== SENDING TRANSACTION MESSAGES ===");
        SendTransactionMessages();

        // Show queue stats
        Console.WriteLine("\n=== QUEUE STATUS ===");
        foreach (var mapping in PatternToQueueMapping)
        {
            var queueName = mapping.Value;
            var result = channel.QueueDeclarePassive(queueName);
            Console.WriteLine($"[QUEUE] {queueName}: {result.MessageCount} messages waiting");
        }

        Console.WriteLine("\nMessages are now waiting in queues. Use option 2 to start consumers.\n");
    }

    private static void StartConsumers()
    {
        Console.WriteLine("\n=== STARTING TOPIC CONSUMERS ===");
        Console.WriteLine("Starting background consumers with different topic patterns...\n");

        // Start consumers using consistent queue names
        var consumerTasks = new List<Task>();
        foreach (var mapping in PatternToQueueMapping)
        {
            var pattern = mapping.Key;
            var queueName = mapping.Value;
            var service = PatternToServiceMapping[pattern];
            
            consumerTasks.Add(Task.Run(() => StartConsumer(pattern, queueName, service)));
        }

        Console.WriteLine("Topic consumers are now running. Watch them process messages based on patterns!");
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
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Topic, durable: true);

        var transactions = new[]
        {
            new { RoutingKey = "us.withdrawal.high", Message = "US withdrawal $15,000 - Account #12345" },
            new { RoutingKey = "us.deposit.medium", Message = "US deposit $5,000 - Account #67890" },
            new { RoutingKey = "eu.withdrawal.low", Message = "EU withdrawal €500 - Account #11111" },
            new { RoutingKey = "eu.transfer.high", Message = "EU transfer €25,000 - Account #22222" },
            new { RoutingKey = "asia.deposit.medium", Message = "Asia deposit ¥500,000 - Account #33333" },
            new { RoutingKey = "us.fraud.high", Message = "🚨 Suspected fraud: US transaction $50,000" },
            new { RoutingKey = "eu.fraud.medium", Message = "🚨 Suspected fraud: EU transaction €8,000" },
            new { RoutingKey = "canada.withdrawal.high", Message = "Canada withdrawal CAD $12,000 - Account #44444" },
            new { RoutingKey = "us.transfer.high", Message = "US wire transfer $30,000 - Account #55555" }
        };

        foreach (var transaction in transactions)
        {
            var body = Encoding.UTF8.GetBytes(transaction.Message);
            
            channel.BasicPublish(
                exchange: ExchangeName,
                routingKey: transaction.RoutingKey,
                basicProperties: null,
                body: body
            );

            Console.WriteLine($"[SENT] {transaction.RoutingKey} -> {transaction.Message}");
            Thread.Sleep(400);
        }
    }

    private static void StartConsumer(string bindingPattern, string queueName, string serviceName)
    {
        try
        {
            using var connection = ConnectionHelper.CreateConnection();
            using var channel = connection.CreateModel();

            // Declare exchange (idempotent)
            channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Topic, durable: true);

            // Use the consistent queue name passed as parameter
            channel.QueueDeclare(queue: queueName, durable: true, exclusive: false, autoDelete: false);

            // Bind queue to exchange with pattern
            channel.QueueBind(queue: queueName, exchange: ExchangeName, routingKey: bindingPattern);

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                var routingKey = ea.RoutingKey;
                Console.WriteLine($"[{serviceName}] ✅ Matched '{routingKey}': {message}");
                
                // Simulate processing time
                Thread.Sleep(800);
                
                // Acknowledge message
                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);
            Console.WriteLine($"[{serviceName}] 🔄 Listening on queue '{queueName}' for pattern: '{bindingPattern}'");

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

    private static void ShowRoutingPatternsInfo()
    {
        Console.WriteLine("\n=== TOPIC EXCHANGE ROUTING PATTERNS ===");
        Console.WriteLine();
        
        Console.WriteLine("🎯 WILDCARD PATTERNS:");
        Console.WriteLine("   • '*' = matches exactly ONE word");
        Console.WriteLine("   • '#' = matches ZERO or MORE words");
        Console.WriteLine();
        
        Console.WriteLine("🏦 BANKING ROUTING EXAMPLES:");
        Console.WriteLine("   Pattern: us.*.*");
        Console.WriteLine("   Matches: us.withdrawal.high, us.deposit.low, us.transfer.medium");
        Console.WriteLine("   Service: US Regional Monitor");
        Console.WriteLine();
        
        Console.WriteLine("   Pattern: *.withdrawal.*");
        Console.WriteLine("   Matches: us.withdrawal.high, eu.withdrawal.low, asia.withdrawal.medium");
        Console.WriteLine("   Service: Global Withdrawal Monitor");
        Console.WriteLine();
        
        Console.WriteLine("   Pattern: *.*.high");
        Console.WriteLine("   Matches: us.transfer.high, eu.withdrawal.high, asia.deposit.high");
        Console.WriteLine("   Service: High Amount Alert Service");
        Console.WriteLine();
        
        Console.WriteLine("   Pattern: eu.#");
        Console.WriteLine("   Matches: eu.withdrawal.low, eu.transfer.high, eu.fraud.medium");
        Console.WriteLine("   Service: EU All Transactions Monitor");
        Console.WriteLine();
        
        Console.WriteLine("   Pattern: #.fraud.#");
        Console.WriteLine("   Matches: us.fraud.high, eu.fraud.medium, any.region.fraud.alert");
        Console.WriteLine("   Service: Fraud Detection System");
        Console.WriteLine();
        
        Console.WriteLine("💡 KEY CONCEPTS:");
        Console.WriteLine("   • Routing keys are dot-separated words (region.type.amount)");
        Console.WriteLine("   • One message can match multiple patterns");
        Console.WriteLine("   • Unmatched messages are discarded");
        Console.WriteLine("   • More flexible than Direct Exchange");
        Console.WriteLine();
        
        Console.WriteLine("Press any key to return...");
        Console.ReadKey();
        Console.WriteLine();
    }
}

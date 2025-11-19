using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace RabbitMqDemo;

/// <summary>
/// Fanout Exchange: Broadcasts messages to all bound queues (ignores routing key)
/// Use Case: Notifications, logging, cache invalidation, system-wide alerts
/// Banking Example: Broadcast system maintenance alerts to all notification services
/// </summary>
public static class FanoutExchangeDemo
{
    private const string ExchangeName = "banking.fanout.exchange";

    // Define consistent queue mappings for fanout services
    private static readonly Dictionary<string, string> ServiceToQueueMapping = new()
    {
        { "Email Notification Service", "queue.email.notifications" },
        { "SMS Alert Service", "queue.sms.alerts" },
        { "Push Notification Service", "queue.push.notifications" },
        { "Audit Logger Service", "queue.audit.logger" },
        { "Cache Invalidation Service", "queue.cache.invalidation" },
        { "Compliance Reporting Service", "queue.compliance.reporting" }
    };

    public static void RunDemo()
    {
        Console.WriteLine("=== FANOUT EXCHANGE DEMO ===");
        Console.WriteLine("Fanout Exchange broadcasts messages to ALL bound queues");
        Console.WriteLine("Banking Use Case: System-wide notifications and alerts");
        Console.WriteLine("Note: Routing key is ignored in fanout exchanges\n");

        while (true)
        {
            Console.WriteLine("Choose an option:");
            Console.WriteLine("1. Setup queues and send broadcast messages (Producer)");
            Console.WriteLine("2. Start consumers to process waiting messages");
            Console.WriteLine("3. Send more broadcast messages");
            Console.WriteLine("4. Show fanout exchange info");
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
                    ShowFanoutExchangeInfo();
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
        Console.WriteLine("\n=== SETTING UP FANOUT EXCHANGE AND QUEUES ===");
        
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Declare exchange
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Fanout, durable: true);

        // Setup queues - all bound to the same fanout exchange
        foreach (var mapping in ServiceToQueueMapping)
        {
            var serviceName = mapping.Key;
            var queueName = mapping.Value;

            channel.QueueDeclare(queue: queueName, durable: true, exclusive: false, autoDelete: false);
            // Note: No routing key needed for fanout - empty string is used
            channel.QueueBind(queue: queueName, exchange: ExchangeName, routingKey: "");
            Console.WriteLine($"[SETUP] Queue '{queueName}' bound to fanout exchange ({serviceName})");
        }

        Console.WriteLine("\n=== SENDING BROADCAST MESSAGES ===");
        SendBroadcastMessages();

        // Show queue stats
        Console.WriteLine("\n=== QUEUE STATUS ===");
        foreach (var mapping in ServiceToQueueMapping)
        {
            var queueName = mapping.Value;
            var result = channel.QueueDeclarePassive(queueName);
            Console.WriteLine($"[QUEUE] {queueName}: {result.MessageCount} messages waiting");
        }

        Console.WriteLine("\nMessages are now waiting in ALL queues. Use option 2 to start consumers.\n");
    }

    private static void StartConsumers()
    {
        Console.WriteLine("\n=== STARTING FANOUT CONSUMERS ===");
        Console.WriteLine("Starting background consumers for all notification services...\n");

        // Start consumers for all services
        var consumerTasks = new List<Task>();
        foreach (var mapping in ServiceToQueueMapping)
        {
            var serviceName = mapping.Key;
            var queueName = mapping.Value;
            
            consumerTasks.Add(Task.Run(() => StartConsumer(queueName, serviceName)));
        }

        Console.WriteLine("Fanout consumers are now running. Watch them ALL process the same broadcast messages!");
        Console.WriteLine("Press any key to stop consumers and return to menu...");
        Console.ReadKey();

        Console.WriteLine("\nStopping consumers...\n");
    }

    private static void SendMoreMessages()
    {
        Console.WriteLine("\n=== SENDING ADDITIONAL BROADCAST MESSAGES ===");
        SendBroadcastMessages();
        Console.WriteLine("Additional broadcast messages sent!\n");
    }

    private static void SendBroadcastMessages()
    {
        using var connection = ConnectionHelper.CreateConnection();
        using var channel = connection.CreateModel();

        // Ensure exchange exists
        channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Fanout, durable: true);

        var systemNotifications = new[]
        {
            "🔧 SYSTEM MAINTENANCE: Banking system will be down for maintenance from 2:00 AM to 4:00 AM EST",
            "🔒 SECURITY ALERT: New fraud detection rules have been activated across all channels",
            "📈 RATE CHANGE: Interest rates updated effective immediately - Prime rate now 7.25%",
            "📱 SERVICE UPDATE: Mobile banking app version 2.1 is now available with enhanced security",
            "📋 COMPLIANCE NOTICE: New KYC requirements effective next month - Please review updated procedures",
            "⚠️ INCIDENT ALERT: Temporary slowdown detected in payment processing - Investigating",
            "✅ SYSTEM RECOVERY: All services restored to normal operation"
        };

        foreach (var notification in systemNotifications)
        {
            var body = Encoding.UTF8.GetBytes(notification);
            
            // Note: routing key is ignored in fanout exchange, but we still need to provide one
            channel.BasicPublish(
                exchange: ExchangeName,
                routingKey: "", // Ignored in fanout - could be anything
                basicProperties: null,
                body: body
            );

            Console.WriteLine($"[BROADCAST] {notification}");
            Thread.Sleep(600);
        }
    }

    private static void StartConsumer(string queueName, string serviceName)
    {
        try
        {
            using var connection = ConnectionHelper.CreateConnection();
            using var channel = connection.CreateModel();

            // Declare exchange (idempotent)
            channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Fanout, durable: true);

            // Use the consistent queue name passed as parameter
            channel.QueueDeclare(queue: queueName, durable: true, exclusive: false, autoDelete: false);

            // Bind queue to exchange (no routing key needed for fanout)
            channel.QueueBind(queue: queueName, exchange: ExchangeName, routingKey: "");

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                Console.WriteLine($"[{serviceName}] ✅ Processing: {message}");
                
                // Simulate different processing times for different services
                var processingTime = serviceName switch
                {
                    "Email Notification Service" => 1200,
                    "SMS Alert Service" => 800,
                    "Push Notification Service" => 600,
                    "Audit Logger Service" => 400,
                    "Cache Invalidation Service" => 300,
                    "Compliance Reporting Service" => 1500,
                    _ => 1000
                };
                
                Thread.Sleep(processingTime);
                
                // Acknowledge message
                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);
            Console.WriteLine($"[{serviceName}] 🔄 Ready to receive broadcast messages from queue '{queueName}'");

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

    private static void ShowFanoutExchangeInfo()
    {
        Console.WriteLine("\n=== FANOUT EXCHANGE INFORMATION ===");
        Console.WriteLine();
        
        Console.WriteLine("📢 FANOUT EXCHANGE CHARACTERISTICS:");
        Console.WriteLine("   • Routing: Broadcasts to ALL bound queues");
        Console.WriteLine("   • Routing Key: IGNORED (can be empty or anything)");
        Console.WriteLine("   • Use Case: System-wide notifications, logging, cache invalidation");
        Console.WriteLine("   • Pattern: Publish-Subscribe (Pub/Sub)");
        Console.WriteLine();
        
        Console.WriteLine("🏦 BANKING FANOUT SCENARIOS:");
        Console.WriteLine("   • System maintenance announcements");
        Console.WriteLine("   • Security alerts and fraud warnings");
        Console.WriteLine("   • Interest rate changes");
        Console.WriteLine("   • Compliance notifications");
        Console.WriteLine("   • Service status updates");
        Console.WriteLine("   • Cache invalidation across all services");
        Console.WriteLine();
        
        Console.WriteLine("📋 CONNECTED SERVICES:");
        foreach (var mapping in ServiceToQueueMapping)
        {
            Console.WriteLine($"   • {mapping.Key} → {mapping.Value}");
        }
        Console.WriteLine();
        
        Console.WriteLine("⚡ KEY BENEFITS:");
        Console.WriteLine("   • Guaranteed delivery to ALL subscribers");
        Console.WriteLine("   • Simple broadcast pattern");
        Console.WriteLine("   • No complex routing logic needed");
        Console.WriteLine("   • Perfect for system-wide events");
        Console.WriteLine("   • Easy to add new subscribers");
        Console.WriteLine();
        
        Console.WriteLine("🔄 MESSAGE FLOW:");
        Console.WriteLine("   1. Publisher sends ONE message to fanout exchange");
        Console.WriteLine("   2. Exchange copies message to ALL bound queues");
        Console.WriteLine("   3. Each service processes the SAME message independently");
        Console.WriteLine("   4. Processing failures in one service don't affect others");
        Console.WriteLine();
        
        Console.WriteLine("Press any key to return...");
        Console.ReadKey();
        Console.WriteLine();
    }
}

namespace RabbitMqDemo;

class Program
{
    static void Main()
    {
        Console.WriteLine("RabbitMQ Exchange Types Demo for Core Banking Systems");
        Console.WriteLine("===================================================");
        Console.WriteLine();
        Console.WriteLine("This demo showcases RabbitMQ exchange types with banking scenarios:");
        Console.WriteLine("- Direct Exchange: Point-to-point routing (payment processors)");
        Console.WriteLine("- Topic Exchange: Pattern-based routing (transaction alerts)");
        Console.WriteLine("- Fanout Exchange: Broadcast messaging (system notifications)");
        Console.WriteLine("- Headers Exchange: Multi-criteria routing (complex business rules)");
        Console.WriteLine("- Uses dedicated virtual host 'banking-demo' for isolation");
        Console.WriteLine();
        Console.WriteLine("Prerequisites: RabbitMQ server running on localhost:5672");
        Console.WriteLine();

        while (true)
        {
            ShowMainMenu();
            var choice = Console.ReadLine();

            try
            {
                switch (choice)
                {
                    case "1":
                        DirectExchangeDemo.RunDemo();
                        break;
                    case "2":
                        TopicExchangeDemo.RunDemo();
                        break;
                    case "3":
                        FanoutExchangeDemo.RunDemo();
                        break;
                    case "4":
                        HeadersExchangeDemo.RunDemo();
                        break;
                    case "5":
                        ShowExchangeComparison();
                        break;
                    case "6":
                        ConnectionHelper.EnsureVirtualHostSetup();
                        Console.WriteLine("Press any key to continue...");
                        Console.ReadKey();
                        break;
                    case "0":
                        Console.WriteLine("Goodbye!");
                        return;
                    default:
                        Console.WriteLine("Invalid choice. Please try again.");
                        break;
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error: {ex.Message}");
                Console.WriteLine("Make sure RabbitMQ server is running and virtual host is set up.");
            }

            Console.WriteLine();
        }
    }

    private static void ShowMainMenu()
    {
        Console.WriteLine("Choose an exchange type to demonstrate:");
        Console.WriteLine("1. Direct Exchange Demo");
        Console.WriteLine("2. Topic Exchange Demo");
        Console.WriteLine("3. Fanout Exchange Demo");
        Console.WriteLine("4. Headers Exchange Demo");
        Console.WriteLine("5. Show Exchange Comparison");
        Console.WriteLine("6. Show Virtual Host Setup Instructions");
        Console.WriteLine("0. Exit");
        Console.Write("Your choice: ");
    }

    private static void ShowExchangeComparison()
    {
        Console.WriteLine("=== RABBITMQ EXCHANGE TYPES COMPARISON ===");
        Console.WriteLine();
        
        Console.WriteLine("📋 DIRECT EXCHANGE");
        Console.WriteLine("   • Routing: Exact routing key match");
        Console.WriteLine("   • Use Case: Point-to-point messaging");
        Console.WriteLine("   • Banking Example: Route payments to specific processors (Visa, MasterCard)");
        Console.WriteLine("   • Pros: Simple, fast, predictable routing");
        Console.WriteLine("   • Cons: Not flexible for complex routing scenarios");
        Console.WriteLine();

        Console.WriteLine("🌟 TOPIC EXCHANGE");
        Console.WriteLine("   • Routing: Wildcard pattern matching (* = one word, # = zero or more words)");
        Console.WriteLine("   • Use Case: Hierarchical and flexible routing");
        Console.WriteLine("   • Banking Example: Transaction alerts by region.type.amount");
        Console.WriteLine("   • Pros: Very flexible, supports complex routing patterns");
        Console.WriteLine("   • Cons: Can be complex to design and debug");
        Console.WriteLine();

        Console.WriteLine("📢 FANOUT EXCHANGE");
        Console.WriteLine("   • Routing: Broadcasts to ALL bound queues (ignores routing key)");
        Console.WriteLine("   • Use Case: Notifications, logging, cache invalidation");
        Console.WriteLine("   • Banking Example: System-wide maintenance alerts");
        Console.WriteLine("   • Pros: Simple broadcast, guaranteed delivery to all consumers");
        Console.WriteLine("   • Cons: Can create unnecessary traffic if not all consumers need all messages");
        Console.WriteLine();

        Console.WriteLine("🏷️ HEADERS EXCHANGE");
        Console.WriteLine("   • Routing: Based on message headers with AND/OR logic");
        Console.WriteLine("   • Use Case: Complex multi-criteria routing");
        Console.WriteLine("   • Banking Example: Route by customer type, amount, region, risk level");
        Console.WriteLine("   • Pros: Most flexible, supports complex business logic");
        Console.WriteLine("   • Cons: More overhead, can be complex to maintain");
        Console.WriteLine();

        Console.WriteLine("💡 CHOOSING THE RIGHT EXCHANGE:");
        Console.WriteLine("   • Use DIRECT for simple 1:1 routing");
        Console.WriteLine("   • Use TOPIC for hierarchical patterns and flexible subscription");
        Console.WriteLine("   • Use FANOUT for broadcasting to all services");
        Console.WriteLine("   • Use HEADERS for complex multi-criteria routing");
        Console.WriteLine("   • Consider performance vs flexibility trade-offs");
        Console.WriteLine();

        Console.WriteLine("🚀 PERFORMANCE ORDER (fastest to slowest):");
        Console.WriteLine("   1. Direct Exchange (fastest)");
        Console.WriteLine("   2. Fanout Exchange");
        Console.WriteLine("   3. Topic Exchange");
        Console.WriteLine("   4. Headers Exchange (most flexible, but slowest)");
        Console.WriteLine();

        Console.WriteLine("Press any key to return to main menu...");
        Console.ReadKey();
    }
}
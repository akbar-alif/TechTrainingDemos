using RabbitMQ.Client;

namespace RabbitMqDemo;

public static class ConnectionHelper
{
    private const string HostName = "localhost";
    private const int Port = 5673;
    private const string UserName = "guest";
    private const string Password = "guest";
    private const string VirtualHost = "banking-demo"; // Dedicated virtual host for banking demo

    public static IConnection CreateConnection()
    {
        var factory = new ConnectionFactory()
        {
            HostName = HostName,
            Port = Port,
            UserName = UserName,
            Password = Password,
            VirtualHost = VirtualHost
        };

        try
        {
            Console.WriteLine($"Connecting to RabbitMQ on virtual host: {VirtualHost}");
            return factory.CreateConnection();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Failed to connect to RabbitMQ: {ex.Message}");
            Console.WriteLine($"Make sure RabbitMQ server is running on localhost:5672");
            Console.WriteLine($"Also ensure virtual host '{VirtualHost}' exists and user has permissions.");
            Console.WriteLine("To create the virtual host, run:");
            Console.WriteLine($"  rabbitmqctl add_vhost {VirtualHost}");
            Console.WriteLine($"  rabbitmqctl set_permissions -p {VirtualHost} guest \".*\" \".*\" \".*\"");
            throw;
        }
    }

    public static void EnsureVirtualHostSetup()
    {
        Console.WriteLine("=== VIRTUAL HOST SETUP INSTRUCTIONS ===");
        Console.WriteLine($"This demo uses a dedicated virtual host: '{VirtualHost}'");
        Console.WriteLine("Please run these commands to set it up:");
        Console.WriteLine();
        Console.WriteLine($"1. Create virtual host:");
        Console.WriteLine($"   rabbitmqctl add_vhost {VirtualHost}");
        Console.WriteLine();
        Console.WriteLine($"2. Grant permissions to guest user:");
        Console.WriteLine($"   rabbitmqctl set_permissions -p {VirtualHost} guest \".*\" \".*\" \".*\"");
        Console.WriteLine();
        Console.WriteLine("3. Or using Docker (if using docker-compose):");
        Console.WriteLine($"   docker exec rabbitmq-demo rabbitmqctl add_vhost {VirtualHost}");
        Console.WriteLine($"   docker exec rabbitmq-demo rabbitmqctl set_permissions -p {VirtualHost} guest \".*\" \".*\" \".*\"");
        Console.WriteLine();
        Console.WriteLine("Benefits of using a separate virtual host:");
        Console.WriteLine("• Isolation from other applications");
        Console.WriteLine("• Independent permissions and policies");
        Console.WriteLine("• Easier management and monitoring");
        Console.WriteLine("• Better security separation");
        Console.WriteLine();
    }
}

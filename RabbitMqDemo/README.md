# RabbitMQ Exchange Types Demo for Core Banking Systems

This project demonstrates all four RabbitMQ exchange types with practical banking scenarios, designed for training core banking system developers.

## 🏦 Banking Scenarios Covered

### 1. Direct Exchange - Payment Processing
- **Use Case**: Route payment requests to specific processors
- **Example**: Visa payments → Visa processor, MasterCard payments → MasterCard processor
- **Routing**: Exact match on routing key
- **Demo Pattern**: Split producer/consumer to show message queuing

### 2. Topic Exchange - Transaction Alerts  
- **Use Case**: Route transaction alerts based on patterns
- **Example**: `us.withdrawal.high` → US high-value withdrawal alerts
- **Routing**: Wildcard patterns (`*` = one word, `#` = zero or more words)
- **Demo Pattern**: Pattern matching with multiple consumers

### 3. Fanout Exchange - System Notifications
- **Use Case**: Broadcast system-wide notifications
- **Example**: Maintenance alerts sent to all notification services
- **Routing**: Broadcast to all bound queues (ignores routing key)
- **Demo Pattern**: One message → All services

### 4. Headers Exchange - Complex Routing
- **Use Case**: Route based on multiple criteria
- **Example**: Route by customer type, amount, region, and risk level
- **Routing**: Message headers with AND/OR logic
- **Demo Pattern**: Multi-criteria business rule routing

## 🚀 Quick Start

### Prerequisites
- .NET 9.0 or later
- RabbitMQ server (see setup instructions below)

### Option 1: Using Docker (Recommended)
1. Install Docker on your machine
2. Run RabbitMQ using the provided docker-compose file:
```bash
docker-compose up -d
```
3. Set up the virtual host:
```bash
./setup-vhost.sh
```
4. RabbitMQ Management UI will be available at: http://localhost:15672
   - Username: `guest`
   - Password: `guest`
   - Virtual Host: `banking-demo`

### Option 2: Install RabbitMQ Locally
1. Download and install RabbitMQ from: https://www.rabbitmq.com/download.html
2. Enable the management plugin:
```bash
rabbitmq-plugins enable rabbitmq_management
```
3. Start RabbitMQ service
4. Create the virtual host:
```bash
rabbitmqctl add_vhost banking-demo
rabbitmqctl set_permissions -p banking-demo guest ".*" ".*" ".*"
```
5. Management UI available at: http://localhost:15672

### Running the Demo
1. Clone/download this project
2. Navigate to the project directory:
```bash
cd RabbitMqDemo
```
3. Build and run the application:
```bash
dotnet build
dotnet run
```
4. Follow the interactive menu to explore each exchange type

## 📚 What You'll Learn

### Exchange Types Comparison
| Exchange Type | Routing Method | Use Case | Banking Example | Performance |
|---------------|----------------|----------|-----------------|-------------|
| **Direct** | Exact routing key match | Point-to-point | Payment processor routing | Fastest |
| **Topic** | Wildcard patterns | Hierarchical routing | Transaction alerts by pattern | Fast |
| **Fanout** | Broadcast to all | Notifications | System-wide alerts | Fast |
| **Headers** | Message headers | Complex criteria | Multi-factor transaction routing | Flexible |

### Key Concepts Demonstrated
- Exchange declaration and configuration
- Queue binding strategies with different patterns
- Message publishing with routing mechanisms
- Consumer implementation with acknowledgments
- Split producer/consumer pattern
- Virtual host isolation
- Error handling and connection management

## 🎯 Training Scenarios

Each demo includes:
- **Real-world banking context**: Relevant to core banking operations
- **Split demo flow**: First produce messages, then consume to show queuing
- **Live message flow**: Watch messages route and queue in real-time
- **Multiple consumers**: See how different services consume messages
- **Queue monitoring**: See message counts in queues before consumption
- **Interactive experience**: Control when to produce vs consume

### Direct Exchange Demo
- Payment routing to specific processors (Visa, MasterCard, Domestic)
- Exact routing key matching demonstration
- Shows undeliverable message handling
- Queue-first approach for training clarity

### Topic Exchange Demo  
- Transaction alerts using hierarchical patterns (`region.type.amount`)
- Wildcard matching (`*` and `#`) with real banking examples
- Multiple pattern subscriptions per message
- Fraud detection and compliance routing

### Fanout Exchange Demo
- System-wide notifications (maintenance, security, compliance)
- Broadcast to all notification services simultaneously
- Shows independent processing by different services
- Demonstrates publish-subscribe pattern

### Headers Exchange Demo
- Complex multi-criteria routing (customer type + amount + region + risk)
- AND/OR logic demonstration with real scenarios
- Enterprise-level business rule routing
- Most sophisticated routing example

## 🏗️ Architecture Features

### Virtual Host Isolation
- Uses dedicated `banking-demo` virtual host
- Isolates demo from other applications
- Proper security separation
- Easy cleanup and management

### Consistent Demo Pattern
- All exchanges follow the same interaction pattern
- Setup → Send Messages → View Queues → Start Consumers
- Educational progression from simple to complex
- Real-time queue monitoring

### Banking-Focused Examples
- Payment processing workflows
- Transaction monitoring and alerts
- Compliance and regulatory scenarios
- Risk assessment and fraud detection
- System maintenance and notifications

## 🔧 Customization

### Modifying Connection Settings
Edit `ConnectionHelper.cs` to change RabbitMQ connection parameters:
```csharp
private const string HostName = "localhost";
private const int Port = 5672;
private const string UserName = "guest";  
private const string Password = "guest";
private const string VirtualHost = "banking-demo";
```

### Adding New Scenarios
Each exchange demo is self-contained in its own class:
- `DirectExchangeDemo.cs` - Point-to-point routing
- `TopicExchangeDemo.cs` - Pattern-based routing
- `FanoutExchangeDemo.cs` - Broadcast messaging
- `HeadersExchangeDemo.cs` - Multi-criteria routing

### Virtual Host Management
Use the provided setup script:
```bash
chmod +x setup-vhost.sh
./setup-vhost.sh
```

## 🐛 Troubleshooting

### Connection Issues
- Ensure RabbitMQ server is running on localhost:5672
- Check firewall settings for port 5672
- Verify credentials (default: guest/guest)
- Ensure virtual host `banking-demo` exists

### Virtual Host Issues
- Run the virtual host setup instructions from the demo menu
- Verify permissions: `rabbitmqctl list_permissions -p banking-demo`
- Check if virtual host exists: `rabbitmqctl list_vhosts`

### Consumer Issues
- If messages remain in queues after starting consumers, check queue names
- Verify exchange and queue bindings in RabbitMQ Management UI
- Check console output for connection errors
- Ensure virtual host is correctly configured

### Permission Errors
- Default guest user only works on localhost
- For remote connections, create a new user:
```bash
rabbitmqctl add_user myuser mypassword
rabbitmqctl set_user_tags myuser administrator
rabbitmqctl set_permissions -p banking-demo myuser ".*" ".*" ".*"
```

## 📖 Additional Resources

- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [RabbitMQ .NET Client Guide](https://www.rabbitmq.com/dotnet.html)
- [Exchange Types Explained](https://www.rabbitmq.com/tutorials/amqp-concepts.html#exchanges)
- [Virtual Hosts Guide](https://www.rabbitmq.com/vhosts.html)

## 🎓 Training Tips

1. **Start with Direct Exchange**: Simplest to understand, builds foundation
2. **Use Management UI**: Monitor queues and exchanges in real-time at http://localhost:15672
3. **Follow the Split Pattern**: Always produce messages first, then consume
4. **Experiment with Patterns**: Try different topic patterns and see routing
5. **Observe Queue Behavior**: Watch message counts before and after consumption
6. **Compare Exchange Types**: Use the built-in comparison feature
7. **Test Edge Cases**: Try unmatched routing keys and invalid headers
8. **Monitor Performance**: Notice the difference in routing speed between exchange types

## 🎯 Learning Objectives

After completing this demo, developers will understand:
- When to use each RabbitMQ exchange type
- How to implement producer/consumer patterns
- Message routing strategies for banking systems
- Queue management and monitoring
- Virtual host isolation benefits
- Error handling and connection management
- Performance considerations for different exchange types

This demo provides hands-on experience with RabbitMQ concepts essential for building robust core banking messaging systems.

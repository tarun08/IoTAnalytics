using Confluent.Kafka;
using System.Text.Json;

public class Worker : BackgroundService
{
    private readonly string topic = "iot-readings";
    private readonly Dictionary<string, DateTime> lastSeen = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "alerting-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var cr = consumer.Consume(stoppingToken);
                var data = JsonSerializer.Deserialize<IoTReading>(cr.Message.Value);

                if (data is not null)
                {
                    lastSeen[data.deviceId] = DateTime.UtcNow;

                    if (data.temperature > 40)
                    {
                        Console.WriteLine($"ALERT: {data.deviceId} temperature is {data.temperature}°C!");
                    }
                }

                foreach (var (device, seenTime) in lastSeen)
                {
                    if ((DateTime.UtcNow - seenTime).TotalSeconds > 30)
                    {
                        Console.WriteLine($"Device Offline: {device}");
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Alerting Error: {ex.Message}");
            }

            await Task.Delay(100, stoppingToken);
        }
    }

    record IoTReading(string deviceId, string region, double temperature, double humidity, DateTime timestamp);
}

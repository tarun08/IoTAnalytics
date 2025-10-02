using Confluent.Kafka;
using System.Text.Json;

namespace AnalyticsService;
public class Worker : BackgroundService
{
    private readonly string topic = "iot-readings";
    private readonly Dictionary<string, List<double>> regionTemps = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "analytics-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var cr = await Task.Run(() => consumer.Consume(stoppingToken), stoppingToken);
                var data = JsonSerializer.Deserialize<IoTReading>(cr.Message.Value);

                if (data is not null)
                {
                    if (!regionTemps.ContainsKey(data.region))
                        regionTemps[data.region] = new List<double>();

                    regionTemps[data.region].Add(data.temperature);
                    var avg = regionTemps[data.region].Average();

                    Console.WriteLine($"Region: {data.region} | Avg Temp: {avg:F2}");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Analytics Error: {ex.Message}");
            }
        }
    }

    record IoTReading(string deviceId, string region, double temperature, double humidity, DateTime timestamp);
}

using Confluent.Kafka;
using System;
using System.Text.Json;
using System.Threading.Tasks;

var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092"
};

var topic = "iot-readings";
var rand = new Random();
var producer = new ProducerBuilder<Null, string>(config).Build();

for (int i = 0; i < 10000; i++)
{
    var deviceId = $"sensor-{rand.Next(1, 20)}";
    var reading = new
    {
        deviceId,
        region = new[]{
                        "Andhra Pradesh", "Arunachal Pradesh", "Assam","Bihar", "Chhattisgarh", "Goa", "Gujarat",
                        "Haryana", "Himachal Pradesh", "Jharkhand", "Karnataka", "Kerala", "Madhya Pradesh",
                        "Maharashtra", "Manipur", "Meghalaya", "Mizoram", "Nagaland", "Odisha", "Punjab",
                        "Rajasthan", "Sikkim",  "Tamil Nadu", "Telangana", "Tripura", "Uttar Pradesh", "Uttarakhand", "West Bengal"
                    }[rand.Next(28)],
        temperature = rand.NextDouble() * 100 /2,
        humidity = rand.Next(20, 80),
        timestamp = DateTime.UtcNow
    };

    var json = JsonSerializer.Serialize(reading);
    await producer.ProduceAsync(topic, new Message<Null, string> { Value = json });

    Console.WriteLine($"Sent: {json}");

    await Task.Delay(1000);
}

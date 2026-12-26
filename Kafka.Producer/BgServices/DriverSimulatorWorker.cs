using Confluent.Kafka;
using RideHailing.Contracts.Setup.Driver;
using RideHailing.Contracts.Setup.Kafka;
using System.Text.Json;

namespace DriverSimulator.BgServices
{
    public sealed class DriverSimulatorWorker : BackgroundService
    {
        private readonly IProducer<string, string> _producer;
        private readonly ILogger<DriverSimulatorWorker> _logger;
        // tracking driver initial locations and updating by N meters, not randomized
        private readonly Dictionary<string, (double Lat, double Lng)> _positions = new();
        private readonly TimeProvider _timeProvider;

        private readonly Random _random = new();

        private const int DriverCount = 50;
        // 50 drivers
        private readonly string[] _driverIds = Enumerable.Range(1, DriverCount).Select(n => $"driver-{n}").ToArray();

        public DriverSimulatorWorker(IProducer<string, string> producer, ILogger<DriverSimulatorWorker> logger, TimeProvider timeProvider)
        {
            _producer = producer;
            _logger = logger;
            _timeProvider = timeProvider;
        }

        // 50 messages per second, one per driver
        protected override async Task ExecuteAsync(CancellationToken ct)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

            while (await timer.WaitForNextTickAsync(ct))
            {
                foreach (var driverId in _driverIds)
                {
                    var (lat, lng) = NextPosition(driverId);
                    await SendAsync(new DriverLocation(Guid.NewGuid(), driverId, lat, lng, _timeProvider.GetUtcNow()), ct);
                }

                _logger.LogInformation("Sent {Count} driver locations", _driverIds.Length);
            }
        }

        private async Task SendAsync(DriverLocation location, CancellationToken ct)
        {
            var message = new Message<string, string>
            {
                Key = location.DriverId,
                Value = JsonSerializer.Serialize(location)
            };

            var result = await _producer.ProduceAsync(Topics.DriverLocations, message, ct);
            // removed for other testings
            //_logger.LogInformation("{DriverId} -> p{Partition} o{Offset}",
            //    location.DriverId, result.Partition.Value, result.Offset.Value);
        }

        private (double Lat, double Lng) NextPosition(string driverId)
        {
            if (!_positions.TryGetValue(driverId, out var p))
            {
                // start somewhere in Tbilisi
                p = (41.65 + _random.NextDouble() * 0.15, 44.70 + _random.NextDouble() * 0.25);   
            }

            // about 0–30 m per tick in a random direction (0.0001degree ~ 11 m)
            p = (p.Lat + (_random.NextDouble() - 0.5) * 0.0005,
                 p.Lng + (_random.NextDouble() - 0.5) * 0.0005);

            // update dict tracking
            _positions[driverId] = p;

            return p;
        }
    }
}

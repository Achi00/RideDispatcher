using Confluent.Kafka;
using DriverSimulator.Routing;
using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;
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
        private readonly IRouteProvider _routeProvider;

        // for osrm requests
        private readonly SemaphoreSlim _osrmSlots = new(10);

        private const int DriverCount = 50;
        // 50 drivers
        private readonly string[] _driverIds = Enumerable.Range(1, DriverCount).Select(n => $"driver-{n}").ToArray();

        public DriverSimulatorWorker(IProducer<string, string> producer, ILogger<DriverSimulatorWorker> logger, TimeProvider timeProvider, IRouteProvider routeProvider)
        {
            _producer = producer;
            _logger = logger;
            _timeProvider = timeProvider;
            _routeProvider = routeProvider;
        }

        // 50 messages per second, one per driver
        protected override async Task ExecuteAsync(CancellationToken ct)
        {
            var last = _timeProvider.GetTimestamp();
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

            while (await timer.WaitForNextTickAsync(ct))
            {
                var elapsed = _timeProvider.GetElapsedTime(last);
                last = _timeProvider.GetTimestamp();

                foreach (var driverId in _driverIds)
                {
                    var (lat, lng) = NextPosition(driverId);
                    await SendAsync(new DriverLocation(Guid.NewGuid(), driverId, lat, lng, _timeProvider.GetUtcNow()), ct);
                }

                _logger.LogInformation("Sent {Count} driver locations", _driverIds.Length);
            }
        }

        private async Task UpdateDriverAsync(SimulatedDriver driver, TimeSpan elapsed, CancellationToken ct)
        {
            // advance driver by generated osrm points, update internal cursor
            if (driver.Route is { IsArrived: false } route)
            {
                driver.Position = route.Advance(elapsed);
                return;
            }

            // get route
            if (driver.PendingRoute is null)
            {
                driver.PendingRoute = LoadRouteAsync(driver.Position, RandomPointInTbilisi(), ct);
                return;
            }

            // the request has finished start driving
            if (driver.PendingRoute.IsCompleted)
            {
                var plan = await driver.PendingRoute; 
                driver.PendingRoute = null;
                driver.Route = plan is null ? null : new DriverRoute(plan, driver.SpeedFactor);
            }
        }

        // loads from route provider
        private async Task<RoutePlan?> LoadRouteAsync(GeoPoint from, GeoPoint to, CancellationToken ct)
        {
            await _osrmSlots.WaitAsync(ct);

            try 
            { 
                return await _routeProvider.GetRouteAsync(from, to, ct); 
            }
            finally 
            { 
                _osrmSlots.Release(); 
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
            
        }
    }
}

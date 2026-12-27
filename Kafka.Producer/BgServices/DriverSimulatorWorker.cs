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

        // generates random pickup point in tbilisi only
        private GeoPoint RandomPointInTbilisi()
        {
            var random = new Random();

            double minLat = 41.62;
            double maxLat = 41.82;
            double minLng = 44.65;
            double maxLng = 45.05;

            return new GeoPoint
            {
                Lat = random.NextDouble() * (maxLat - minLat) + minLat,
                Lng = random.NextDouble() * (maxLng - minLng) + minLng
            };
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
            // removed for other testings
            //_logger.LogInformation("{DriverId} -> p{Partition} o{Offset}",
            //    location.DriverId, result.Partition.Value, result.Offset.Value);
        }

    }

}

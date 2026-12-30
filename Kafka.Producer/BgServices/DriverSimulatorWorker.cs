using Confluent.Kafka;
using DriverSimulator.Channels;
using DriverSimulator.Options;
using DriverSimulator.Routing;
using DriverSimulator.Routing.Commands;
using DriverSimulator.Routing.Enums;
using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;
using Microsoft.Extensions.Options;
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
        private readonly IDriverCommands _commands;
        private readonly IOptionsMonitor<SimulatorOptions> _simulatorOptions;

        // for osrm requests
        private readonly SemaphoreSlim _osrmSlots = new(10);

        // 50 drivers
        private readonly IReadOnlyList<SimulatedDriver> _drivers;
        private readonly Random _random = new Random();


        public DriverSimulatorWorker(IProducer<string, string> producer, ILogger<DriverSimulatorWorker> logger, TimeProvider timeProvider, IRouteProvider routeProvider, IDriverCommands commands, IOptionsMonitor<SimulatorOptions> simulatorOptions)
        {
            _producer = producer;
            _logger = logger;
            _timeProvider = timeProvider;
            _routeProvider = routeProvider;

            // generate 50 random SimulatedDrivers
            _drivers = Enumerable.Range(1, 50)
                .Select(i => new SimulatedDriver(
                    id: $"driver-{i}",
                    start: new GeoPoint(
                        Lat: 41.60 + _random.NextDouble() * 0.10,
                        Lng: 44.75 + _random.NextDouble() * 0.10
                    ),
                    speedFactor: 0.8 + _random.NextDouble() * 0.7
                )).ToList();
            _commands = commands;
            _simulatorOptions = simulatorOptions;
        }

        // 50 messages per second, one per driver
        protected override async Task ExecuteAsync(CancellationToken ct)
        {
            var last = _timeProvider.GetTimestamp();
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

            while (await timer.WaitForNextTickAsync(ct))
            {
                var now = _timeProvider.GetTimestamp();
                var elapsed = _timeProvider.GetElapsedTime(last, now);
                last = now;

                try
                {
                    // apply command via channel
                    while (_commands.TryRead(out var command))
                    {
                        Apply(command);
                    }

                    var tasks = new List<Task>(_drivers.Count);

                    foreach (var driver in _drivers)
                    {
                        try
                        {
                            await UpdateDriverAsync(driver, elapsed, ct);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            _logger.LogWarning(ex, "{DriverId}: route update failed", driver.Id);
                        }

                        var location = new DriverLocation(
                            Guid.NewGuid(), driver.Id, driver.Position.Lat, driver.Position.Lng, _timeProvider.GetUtcNow());
                        
                        tasks.Add(SendAsync(location, ct));
                    }

                    // publish all drivers same time
                    await Task.WhenAll(tasks);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogError(ex, "Simulator tick failed, continuing with the next one");
                }

                _logger.LogInformation(
                    "Tick {Elapsed:F1}s: {Driving} driving, {AtPickup} at pickup, {Waiting} waiting for a route",
                    elapsed.TotalSeconds,
                    _drivers.Count(d => d.Route is { IsArrived: false }),
                    _drivers.Count(d => d.Activity == DriverActivity.AtPickup),
                    _drivers.Count(d => d.Activity != DriverActivity.AtPickup && (d.Route is null || d.Route.IsArrived)));
            }
        }

        // updates state of driver in memory based on command
        private void Apply(DriverCommand command)
        {
            var driver = _drivers.FirstOrDefault(d => d.Id == command.DriverId);
            if (driver is null)
            {
                _logger.LogWarning("Command for unknown driver {DriverId}", command.DriverId);
                return;
            }

            switch (command)
            {
                case GoToPickup go:
                    driver.Activity = DriverActivity.ToPickup;
                    driver.RideId = go.RideId;
                    driver.Pickup = go.Pickup;
                    driver.Route = null;
                    driver.PendingRoute = null;
                    driver.NextRouteAttemptAt = default;
                    _logger.LogInformation("{DriverId}: heading to pickup for ride {RideId}", driver.Id, go.RideId);
                    break;
                case StopRide stop when driver.RideId == stop.RideId:
                    driver.Activity = DriverActivity.Roaming;
                    driver.RideId = null;
                    driver.Pickup = null;
                    driver.Route = null;
                    driver.PendingRoute = null;
                    driver.NextRouteAttemptAt = default;
                    _logger.LogInformation("{DriverId}: ride cancelled", driver.Id);
                    break;


                default: break;
            }
        }

        private async Task UpdateDriverAsync(SimulatedDriver driver, TimeSpan elapsed, CancellationToken ct)
        {
            // driver idles waits for passenger
            if (driver.Activity == DriverActivity.AtPickup)
            {
                return;
            }

            // advance driver by generated osrm points, update internal cursor
            if (driver.Route is { IsArrived: false } route)
            {
                // TESTING seeping up driver movement in route
                driver.Position = route.Advance(elapsed * _simulatorOptions.CurrentValue.TimeScale);
                return;
            }

            // finished route was the one to the pickup
            if (driver.Activity == DriverActivity.ToPickup && driver.Route is { IsArrived: true })
            {
                driver.Activity = DriverActivity.AtPickup;
                driver.Route = null;
                _logger.LogInformation("{DriverId}: arrived at pickup for ride {RideId}", driver.Id, driver.RideId);
                
                return;
            }

            // get route
            if (driver.PendingRoute is null)
            {
                // in case OSRM down add artificial back-off
                if (_timeProvider.GetUtcNow() < driver.NextRouteAttemptAt)
                {
                    // skip "this" driver
                    return;
                }

                // destination depends on the activity
                var destination = driver is { Activity: DriverActivity.ToPickup, Pickup: { } pickup }
                    ? pickup
                    : RandomPointInTbilisi();

                driver.PendingRoute = LoadRouteAsync(driver.Position, RandomPointInTbilisi(), ct);
                return;
            }

            // the request has finished start driving
            if (driver.PendingRoute.IsCompleted)
            {
                var pending = driver.PendingRoute;
                // clear before await in case of ex
                driver.PendingRoute = null;

                // set value to 5 sec later
                driver.NextRouteAttemptAt = _timeProvider.GetUtcNow().AddSeconds(5);

                var plan = await pending;

                if (plan is not null)
                {
                    driver.Route = new DriverRoute(plan, driver.SpeedFactor);
                }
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

using DriverSimulator.Routing.Enums;

namespace DriverSimulator.Routing.Models
{
    public sealed class SimulatedDriver(string id, GeoPoint start, double speedFactor)
    {
        public string Id { get; } = id;
        public double SpeedFactor { get; } = speedFactor;
        public GeoPoint Position { get; set; } = start;
        public DriverRoute? Route { get; set; }
        public Task<RoutePlan?>? PendingRoute { get; set; }
        public DateTimeOffset NextRouteAttemptAt { get; set; }
        // defines driver status while on ride
        public DriverActivity Activity { get; set; }
        public Guid? RideId { get; set; }
        public GeoPoint? Pickup { get; set; }
    }
}

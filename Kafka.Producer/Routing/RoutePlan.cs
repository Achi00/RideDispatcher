using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing
{
    public sealed record RoutePlan(IReadOnlyList<GeoPoint> Points, IReadOnlyList<double> DurationsSec);
}

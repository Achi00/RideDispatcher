using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing.Interfaces
{
    public interface IRouteProvider
    {
        Task<RoutePlan?> GetRouteAsync(GeoPoint from, GeoPoint to, CancellationToken ct);
    }
}

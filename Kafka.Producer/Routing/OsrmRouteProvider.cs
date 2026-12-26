using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing
{
    public sealed class OsrmRouteProvider : IRouteProvider
    {
        public Task<RoutePlan?> GetRouteAsync(GeoPoint from, GeoPoint to, CancellationToken ct)
        {
            throw new NotImplementedException();
        }
    }
}

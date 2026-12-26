using Confluent.Kafka;
using DriverSimulator.Http;
using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing
{
    public sealed class OsrmRouteProvider : IRouteProvider
    {
        private readonly RouteClient _routeClient;
        private readonly ILogger<OsrmRouteProvider> _logger;

        public OsrmRouteProvider(RouteClient routeClient, ILogger<OsrmRouteProvider> logger)
        {
            _routeClient = routeClient;
            _logger = logger;
        }

        public async Task<RoutePlan?> GetRouteAsync(GeoPoint from, GeoPoint to, CancellationToken ct)
        {
            try
            {
                using var response = await _routeClient.GetAsync(from.Lng, from.Lat, to.Lng, to.Lat, ct);
                if (!response.IsSuccessStatusCode)
                {
                    _logger.LogWarning("OSRM returned {Status} for {Uri}", (int)response.StatusCode, requestUri);
                    return null;
                }
                // read and map after
            }
            // timeout
            catch (Exception ex) when (ex is HttpRequestException || (ex is TaskCanceledException && !ct.IsCancellationRequested))
            {
                _logger.LogWarning("OSRM unreachable: {Reason}", ex.Message);
                return null;
            }
        }
    }
}

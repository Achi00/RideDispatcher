using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;
using System.Globalization;
using System.Net.Http.Json;

namespace DriverSimulator.Routing
{
    public sealed class OsrmRouteProvider : IRouteProvider
    {
        private readonly IHttpClientFactory _httpClientFactory;
        private readonly ILogger<OsrmRouteProvider> _logger;

        public OsrmRouteProvider(IHttpClientFactory httpClientFactory, ILogger<OsrmRouteProvider> logger)
        {
            _httpClientFactory = httpClientFactory;
            _logger = logger;
        }

        public async Task<RoutePlan?> GetRouteAsync(GeoPoint from, GeoPoint to, CancellationToken ct)
        {
            var client = _httpClientFactory.CreateClient("Route");

            // TODO: try other settings of params later
            var requestUri = string.Format(
                CultureInfo.InvariantCulture,
                "route/v1/driving/{0},{1};{2},{3}?overview=full&geometries=geojson&annotations=duration",
                from.Lng, from.Lat, to.Lng, to.Lat);

            try
            {
                using var response = await client.GetAsync(requestUri, ct);

                if (!response.IsSuccessStatusCode)
                {
                    _logger.LogWarning("OSRM returned {Status} for {Uri}", (int)response.StatusCode, requestUri);
                    return null;
                }

                var body = await response.Content.ReadFromJsonAsync<OsrmResponse>(ct);

                // TODO: body to RoutePlan mapping
                return new RoutePlan(null, null);
            }
            catch (Exception ex) when (ex is HttpRequestException
                || (ex is TaskCanceledException && !ct.IsCancellationRequested))
            {
                _logger.LogWarning("OSRM unreachable: {Reason}", ex.Message);
                return null;
            }
        }

        // private records only used to handle http client data
        private sealed record OsrmResponse(List<OsrmRoute> Routes);
        private sealed record OsrmRoute(OsrmGeometry Geometry, List<OsrmLeg> Legs);
        // [lng, lat]
        private sealed record OsrmGeometry(List<double[]> Coordinates);
        private sealed record OsrmLeg(OsrmAnnotation Annotation);
        private sealed record OsrmAnnotation(List<double> Duration);
    }
}

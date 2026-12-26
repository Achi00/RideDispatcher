using Microsoft.AspNetCore.WebUtilities;
using System.Globalization;

namespace DriverSimulator.Http
{
    public sealed class RouteClient
    {
        private readonly IHttpClientFactory _httpClientFactory;

        public RouteClient(IHttpClientFactory httpClientFactory)
        {
            _httpClientFactory = httpClientFactory;
        }

        public async Task<string> SentRouteToOsrm(double start_lng, double start_lat, double dest_lng, double dest_lat)
        {
            // "Route" client registered in DI
            var client = _httpClientFactory.CreateClient("Route");

            // coordinates into the path using InvariantCulture
            string coordinatesPath = string.Format(
                CultureInfo.InvariantCulture,
                "route/v1/driving/{0},{1};{2},{3}",
                start_lng, start_lat, dest_lng, dest_lat);

            // query params for OSRM
            var queryParams = new Dictionary<string, string?>
            {
                ["overview"] = "full",
                ["geometries"] = "geojson",
                ["annotations"] = "duration"
            };

            string requestUri = QueryHelpers.AddQueryString(coordinatesPath, queryParams);

            HttpResponseMessage response = await client.GetAsync(requestUri);
            response.EnsureSuccessStatusCode();

            return await response.Content.ReadAsStringAsync();
        }
    }
}

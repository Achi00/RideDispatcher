namespace DriverSimulator.Http
{
    public sealed class RouteClient
    {
        private readonly IHttpClientFactory _httpClientFactory;

        public RouteClient(IHttpClientFactory httpClientFactory)
        {
            _httpClientFactory = httpClientFactory;
        }

        public async Task SentRouteToOsrm(double start_lng, double start_lat, double dest_lng, double dest_lat)
        {
            // "Route" client registered in DI
            using var client = _httpClientFactory.CreateClient("Route");

            var queryParams = new Dictionary<string, double>
            {
                ["start_lng"] = start_lng,
                ["start_lat"] = start_lat,
                ["dest_lng"] = dest_lng,
                ["dest_lat"] = dest_lat
            };
        }
    }
}

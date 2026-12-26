using DriverSimulator.ResultTypes;
using System.Net;
using System.Net.Http.Json;

namespace DriverSimulator.Http
{
    public sealed class DispatchClient
    {
        private readonly IHttpClientFactory _httpClientFactory;

        public DispatchClient(IHttpClientFactory httpClientFactory)
        {
            _httpClientFactory = httpClientFactory;
        }

        public Task<OfferActionResult> AcceptOfferAsync(Guid rideId, string driverId, CancellationToken ct = default)
         => SendOfferActionAsync($"offers/{rideId}/accept", driverId, ct);

        public Task<OfferActionResult> DeclineOfferAsync(Guid rideId, string driverId, CancellationToken ct = default)
            => SendOfferActionAsync($"offers/{rideId}/decline", driverId, ct);

        private async Task<OfferActionResult> SendOfferActionAsync(string url, string driverId, CancellationToken ct)
        {
            // "Dispatch" client registered in DI
            using var client = _httpClientFactory.CreateClient("Dispatch");

            // will be serialized by PostAsJsonAsync method
            var payload = new { driverId };

            using var response = await client.PostAsJsonAsync(url, payload, ct);

            switch (response.StatusCode)
            {
                // 204
                case HttpStatusCode.NoContent:
                    return new OfferActionResult.AcceptedOrDeclined();

                // 404
                case HttpStatusCode.NotFound:
                    return new OfferActionResult.NotFound();

                // 409
                case HttpStatusCode.Conflict:
                    var problem = await response.Content.ReadFromJsonAsync<ApiProblemDetails>(ct);
                    return new OfferActionResult.Conflict(problem);

                // throws HttpRequestException on 500, 401, 400, etc...
                default:
                    response.EnsureSuccessStatusCode();
                    throw new InvalidOperationException($"Unexpected status code: {response.StatusCode}");
            }
        }
    }
}

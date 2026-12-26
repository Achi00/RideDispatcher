using Dispatch.Worker.RideMatches.Locations;
using RideHailing.Contracts.Locations;

namespace Dispatch.Worker.RideMatches.Infrastructure.Locations
{
    // only class that knows about gRPC, adapter
    public sealed class GrpcDriverLocator : IDriverLocator
    {
        // grpc client
        private readonly DriverLocator.DriverLocatorClient _client;

        public GrpcDriverLocator(DriverLocator.DriverLocatorClient client)
        {
            _client = client;
        }

        private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(2);

        public async Task<IReadOnlyList<DriverCandidate>> FindNearbyAsync(
            double lat, double lng, double radiusKm, int limit, CancellationToken ct)
        {
            // already sorted driver response
            var response = await _client.FindNearbyDriversAsync(
                new NearbyDriversRequest { Lat = lat, Lng = lng, RadiusKm = radiusKm, Limit = limit },
                deadline: DateTime.UtcNow.Add(CallTimeout),
                cancellationToken: ct);

            return response.Drivers
                .Select(d => new DriverCandidate(d.DriverId, d.DistanceKm))
                .ToList();
        }
    }
}

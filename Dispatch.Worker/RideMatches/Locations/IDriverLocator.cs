namespace Dispatch.Worker.RideMatches.Locations
{
    public interface IDriverLocator
    {
        Task<IReadOnlyList<DriverCandidate>> FindNearbyAsync(double lat, double lng, double radiusKm, int limit, CancellationToken ct);
    }
}

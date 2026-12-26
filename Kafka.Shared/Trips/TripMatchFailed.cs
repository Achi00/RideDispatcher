namespace RideHailing.Contracts.Trips
{
    public sealed record TripMatchFailed(Guid EventId, Guid RideId, string Reason, int Version, DateTimeOffset FailedAt);
}

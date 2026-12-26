namespace RideHailing.Contracts.Dispatch.Drivers
{
    public sealed record DriverDeclined(Guid EventId, Guid rideId, string driverId, DateTimeOffset utcNow);
}

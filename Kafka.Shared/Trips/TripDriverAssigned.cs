namespace RideHailing.Contracts.Trips
{
    public sealed record TripDriverAssigned(Guid EventId, Guid RideId, string DriverId, int Version, DateTimeOffset AssignedAt);

}

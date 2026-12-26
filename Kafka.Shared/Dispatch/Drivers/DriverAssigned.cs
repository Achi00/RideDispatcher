namespace RideHailing.Contracts.Dispatch.Drivers
{
    public sealed record DriverAssigned(Guid EventId, Guid RideId, string DriverId, DateTimeOffset AssignedAt);
}

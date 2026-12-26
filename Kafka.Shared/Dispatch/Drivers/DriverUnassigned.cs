using RideHailing.Contracts.Dispatch.Interfaces;

namespace RideHailing.Contracts.Dispatch.Drivers
{
    public sealed record DriverUnassigned(Guid EventId, Guid RideId, string DriverId, string Reason, DateTimeOffset UnassignedAt) : IEvent;
}

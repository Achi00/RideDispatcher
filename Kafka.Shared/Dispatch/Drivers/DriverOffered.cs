namespace RideHailing.Contracts.Dispatch.Drivers
{
    public sealed record DriverOffered(
        Guid EventId,
        Guid RideId,
        string DriverId,
        double PickupLat,
        double PickupLng,
        double DestinationLat,
        double DestinationLng,
        DateTimeOffset ExpiresAt);
}

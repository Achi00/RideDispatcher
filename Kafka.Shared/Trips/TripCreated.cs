namespace RideHailing.Contracts.Trips
{
    public sealed record TripCreated(
        Guid EventId,
        Guid RideId,
        string RiderId,
        double PickupLat,
        double PickupLng,
        double DestinationLat,
        double DestinationLng,
        int Version,
        DateTimeOffset CreatedAt);
}

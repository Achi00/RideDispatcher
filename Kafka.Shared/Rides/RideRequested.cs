namespace RideHailing.Contracts.Rides
{
    public sealed record RideRequested(
        Guid EventId, 
        Guid RideId, 
        string RiderId, 
        double PickupLat, 
        double PickupLng,
        double DestinationLat, 
        double DestinationLng, 
        DateTimeOffset RequestedAt
    );
}

namespace RideHailing.Contracts.Rides
{
    public sealed record RideRequested(
        Guid EventId, 
        Guid RideId, 
        string RiderId, 
        double PickupLat, 
        double DestinationLat, 
        double DestinationLng, 
        double PickupLng, 
        DateTimeOffset RequestedAt
    );
}

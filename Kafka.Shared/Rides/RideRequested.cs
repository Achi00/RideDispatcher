namespace RideHailing.Contracts.Rides
{
    public sealed record RideRequested(
        Guid EventId, 
        Guid RideId, 
        string RiderId, 
        double PickupLat, 
        double DestionationLat, 
        double DestionationLng, 
        double PickupLng, 
        DateTimeOffset RequestedAt
    );
}

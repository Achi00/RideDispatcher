namespace Trips.Worker.Trips
{
    public sealed class Trip
    {
        public Guid RideId { get; init; }
        public required string RiderId { get; init; }
        public double PickupLat { get; init; }
        public double PickupLng { get; init; }
        public double DestinationLat { get; init; }
        public double DestinationLng { get; init; }
        public required TripStatus Status { get; init; }
        public DateTime RequestedAt { get; init; }
        public int Version { get; set; }
    }
}

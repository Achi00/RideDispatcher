using Dispatch.Worker.RideMatches.Enums;

namespace Dispatch.Worker.RideMatches.Model
{
    public sealed class RideMatch
    {
        public Guid RideId { get; init; }
        public required string RiderId { get; init; }
        public double PickupLat { get; init; }
        public double PickupLng { get; init; }
        public double DestinationLat { get; init; }
        public double DestinationLng { get; init; }
        public RideMatchStatus Status { get; init; }
        public string? CurrentDriverId { get; init; }
        public DateTime? OfferExpiresAt { get; init; }
        public DateTime Deadline { get; init; }
        public int TripVersion { get; init; }
    }
}

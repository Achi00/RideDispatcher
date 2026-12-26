using RideHailing.Contracts.Dispatch.Interfaces;

namespace RideHailing.Contracts.Dispatch.Offers
{
    public sealed record OfferWithdrawn(Guid EventId, Guid RideId, string DriverId, string Reason, DateTimeOffset WithdrawnAt) : IEvent;
}

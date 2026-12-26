namespace RideHailing.Contracts.Dispatch.Offers
{
    public sealed record MatchSucceeded(Guid EventId, Guid RideId, DateTimeOffset SucceededAt);
}

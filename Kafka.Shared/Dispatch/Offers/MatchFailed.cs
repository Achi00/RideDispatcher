namespace RideHailing.Contracts.Dispatch.Offers
{
    public sealed record MatchFailed(Guid EventId, Guid RideId, string Reason, DateTimeOffset FailedAt);
}

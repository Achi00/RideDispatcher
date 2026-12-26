namespace Dispatch.Worker.RideMatches.Services
{
    public interface IMatchFailer
    {
        Task FailAsync(Guid rideId, string reason, CancellationToken ct);
    }
}
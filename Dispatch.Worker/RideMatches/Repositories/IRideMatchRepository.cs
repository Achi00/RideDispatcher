using Dispatch.Worker.RideMatches.Model;

namespace Dispatch.Worker.RideMatches.Repositories
{
    public interface IRideMatchRepository
    {
        Task AddAsync(RideMatch match);
        Task<RideMatch?> GetAsync(Guid rideId);
        Task<EndedMatch?> TryCancelAsync(Guid rideId, int version);
        Task<string?> TryExpireOfferAsync(Guid rideId);
        Task<EndedMatch?> TryFailExpiredAsync(Guid rideId);
        Task<bool> TryMarkOfferedAsync(Guid rideId, string driverId, DateTime expiresAt);
        Task<bool> TryMarkSearchingAgainAsync(Guid rideId, string driverId);
        Task<bool> TryMatchDriverAsync(Guid rideId, string driverId);
    }
}
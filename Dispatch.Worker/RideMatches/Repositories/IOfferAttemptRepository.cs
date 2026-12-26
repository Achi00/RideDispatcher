using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;

namespace Dispatch.Worker.RideMatches.Repositories
{
    public interface IOfferAttemptRepository
    {
        Task AddAsync(OfferAttempt offerAttempt);
        Task<HashSet<string>> GetTriedDriverIdsAsync(Guid rideId);
        Task SetOutcomeAsync(Guid rideId, string driverId, OfferOutcome outcome);
    }
}
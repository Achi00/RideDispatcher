using Rides.Api.Rides.Models;

namespace Rides.Api.Rides.Repositories
{
    public interface IRideRepository
    {
        Task CreateRide(Ride ride);
        Task<bool> TryCancelAsync(Guid rideId, string riderId);
    }
}
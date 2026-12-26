namespace Trips.Worker.Trips
{
    public interface ITripRepository
    {
        Task CreateTripAsync(Trip trip);
        Task<int?> TryAssignDriverAsync(Guid rideId, string driverId);
        Task<int?> TryCancelAsync(Guid rideId);
        Task<int?> TryFailMatchingAsync(Guid rideId);
    }
}
namespace Dispatch.Worker.Reservations
{
    public interface IDriverReservations
    {
        Task ClearBusyAsync(string driverId, Guid rideId);
        Task ForceClearBusyAsync(string driverId);
        Task<string[]> GetBusyDriverIdsAsync();
        Task<bool> IsBusyAsync(string driverId);
        Task MarkBusyAsync(string driverId, Guid rideId);
        Task ReleaseAsync(string driverId, Guid rideId);
        IAsyncEnumerable<string> ScanBusyDriverIdsAsync();
        Task<bool> TryReserveAsync(string driverId, Guid rideId, TimeSpan ttl);
    }
}
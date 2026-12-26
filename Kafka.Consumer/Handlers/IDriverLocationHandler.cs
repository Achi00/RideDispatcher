using RideHailing.Contracts.Setup.Driver;

namespace LocationService.Handlers
{
    public interface IDriverLocationHandler
    {
        Task HandleAsync(DriverLocation location, CancellationToken ct);
    }
}
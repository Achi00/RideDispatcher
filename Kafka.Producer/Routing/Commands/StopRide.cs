namespace DriverSimulator.Routing.Commands
{
    public sealed record StopRide(string DriverId, Guid RideId) : DriverCommand(DriverId, RideId);
}

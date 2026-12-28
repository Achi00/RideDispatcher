namespace DriverSimulator.Routing.Commands
{
    public abstract record DriverCommand(string DriverId, Guid RideId);

}

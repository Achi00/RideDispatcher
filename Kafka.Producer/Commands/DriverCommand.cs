namespace DriverSimulator.Commands
{
    public abstract record DriverCommand(string DriverId, Guid RideId);

}

using DriverSimulator.Routing.Models;

namespace DriverSimulator.Commands
{
    public sealed record GoToPickup(string DriverId, Guid RideId, GeoPoint Pickup) : DriverCommand(DriverId, RideId);

}

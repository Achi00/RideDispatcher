using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing.Commands
{
    public sealed record GoToPickup(string DriverId, Guid RideId, GeoPoint Pickup) : DriverCommand(DriverId, RideId);

}

namespace RideHailing.Contracts.Setup.Driver
{
    public record DriverLocation(Guid EventId, string DriverId, double Lat, double Lng, DateTimeOffset Timestamp);

}

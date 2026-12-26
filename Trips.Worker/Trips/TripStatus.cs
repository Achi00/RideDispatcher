namespace Trips.Worker.Trips
{
    public enum TripStatus 
    { 
        AwaitingDriver,
        DriverAssigned,
        NoDriverFound,
        InProgress, 
        Completed, 
        Cancelled 
    }
}

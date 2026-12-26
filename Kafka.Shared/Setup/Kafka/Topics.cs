namespace RideHailing.Contracts.Setup.Kafka
{
    public static class Topics
    {
        // driver
        public const string DriverLocations = "driver-locations";
        public const int DriverLocationsPartitions = 3;
        // ride
        public const string RideEvents = "ride-events";
        public const int RideEventsPartitions = 3;
        // trips
        public const string TripEvents = "trip-events";
        public const int TripEventsPartitions = 3;

        // dispatch
        public const string DispatchEvents = "dispatch-events";
        public const int DispatchEventsPartitions = 3;
        // ride offers
        public const string DriverOffers = "driver-offers";
        public const int DriverOffersPartitions = 3;


        // for group based dlq and retry, avoids shared topics for corrupt or missleading results
        public static string DeadLetter(string groupId, string topic) => $"{groupId}.{topic}.dlq";
        public static string Retry(string groupId, string topic) => $"{groupId}.{topic}.retry";
    }
}

using Microsoft.Extensions.Logging;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Driver;
using RideHailing.Contracts.Trips;
using System.ComponentModel.DataAnnotations;

namespace RideHailing.BuildingBlocks.Validations
{
    public static class RideEventValidationExtensions
    {   
        public static void Validate(this RideRequested e)
        {
            ArgumentNullException.ThrowIfNull(e);
            ValidateBaseEvent(e.EventId, e.RideId, e.RiderId);

            if (e.PickupLat is < -90 or > 90)
                throw new ValidationException($"PickupLat out of range: {e.PickupLat}");
            if (e.PickupLng is < -180 or > 180)
                throw new ValidationException($"PickupLng out of range: {e.PickupLng}");
        }
        public static void Validate(this TripCreated e)
        {
            ArgumentNullException.ThrowIfNull(e);
            ValidateBaseEvent(e.EventId, e.RideId, e.RiderId);

            if (e.PickupLat is < -90 or > 90)
                throw new ValidationException($"PickupLat out of range: {e.PickupLat}");
            if (e.PickupLng is < -180 or > 180)
                throw new ValidationException($"PickupLng out of range: {e.PickupLng}");
        }
        public static void Validate(this TripCancelled e)
        {
            ArgumentNullException.ThrowIfNull(e);
            if (e.EventId == Guid.Empty)
                throw new ValidationException("EventId is empty");
            if (e.RideId == Guid.Empty)
                throw new ValidationException("RideId is empty");
            if (e.Version < 1)
                throw new ValidationException("Version can not be zero or negative value");
        }
        public static void Validate(this DriverLocation e)
        {
            ArgumentNullException.ThrowIfNull(e);
            if (e.EventId == Guid.Empty)
                throw new ValidationException("EventId is empty");
            if (string.IsNullOrWhiteSpace(e.DriverId))
                throw new ValidationException("DriverId is empty");

            if (e.Lat is < -90 or > 90)
                throw new ValidationException($"Lat out of range: {e.Lat}");
            if (e.Lng is < -180 or > 180)
                throw new ValidationException($"Lng out of range: {e.Lng}");
        }

        public static void Validate(this DriverAssigned e)
        {
            ArgumentNullException.ThrowIfNull(e);
            if (e.EventId == Guid.Empty)
                throw new ValidationException("EventId is empty");
            if (string.IsNullOrWhiteSpace(e.DriverId))
                throw new ValidationException("DriverId is empty");
            if (e.RideId == Guid.Empty)
                throw new ValidationException("RideId is empty");
        }
        public static void Validate(this MatchFailed e)
        {
            ArgumentNullException.ThrowIfNull(e);
            if (e.EventId == Guid.Empty)
                throw new ValidationException("EventId is empty");
            if (string.IsNullOrWhiteSpace(e.Reason))
                throw new ValidationException("Reason is empty");
            if (e.RideId == Guid.Empty)
                throw new ValidationException("RideId is empty");
        }
        public static void Validate(this RideCancelled e)
        {
            ArgumentNullException.ThrowIfNull(e);
            ValidateBaseEvent(e.EventId, e.RideId, e.RiderId);
        }

        // will use general base validation for all events
        private static void ValidateBaseEvent(Guid eventId, Guid rideId, string riderId)
        {
            if (eventId == Guid.Empty)
                throw new ValidationException("EventId is empty");
            if (rideId == Guid.Empty)
                throw new ValidationException("RideId is empty");
            if (string.IsNullOrWhiteSpace(riderId))
                throw new ValidationException("RiderId is empty");
        }
    }
}

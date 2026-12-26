using Dapper;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace Trips.Worker.Trips
{
    public sealed class TripRepository : ITripRepository
    {
        private readonly IUnitOfWork _unitOfWork;

        public TripRepository(IUnitOfWork unitOfWork)
        {
            _unitOfWork = unitOfWork;
        }

        public Task CreateTripAsync(Trip trip)
        {
            var parameters = new
            {
                trip.RideId,
                trip.RiderId,
                trip.PickupLat,
                trip.PickupLng,
                Status = trip.Status.ToString(),
                trip.RequestedAt
            };

            return _unitOfWork.Connection.ExecuteAsync("""
                INSERT INTO dbo.Trips (RideId, RiderId, PickupLat, PickupLng, Status, RequestedAt)
            VALUES (@RideId, @RiderId, @PickupLat, @PickupLng, @Status, @RequestedAt)
            """, parameters, _unitOfWork.Transaction);
        }

        // returns version of trip
        public Task<int?> TryCancelAsync(Guid rideId) =>
            _unitOfWork.Connection.QuerySingleOrDefaultAsync<int?>("""
                UPDATE dbo.Trips
                SET Status = 'Cancelled', Version = Version + 1
                OUTPUT inserted.Version
                WHERE RideId = @RideId AND Status IN ('AwaitingDriver', 'DriverAssigned')
                """, new { RideId = rideId }, _unitOfWork.Transaction);

        // try assign driver to drip, when message was sent from dispatch
        public Task<int?> TryAssignDriverAsync(Guid rideId, string driverId) =>
            _unitOfWork.Connection.QuerySingleOrDefaultAsync<int?>($"""
                UPDATE dbo.Trips
                SET Status = '{nameof(TripStatus.DriverAssigned)}', DriverId = @DriverId, Version = Version + 1
                OUTPUT inserted.Version
                WHERE RideId = @RideId AND Status = '{nameof(TripStatus.AwaitingDriver)}'
                """, new { RideId = rideId, DriverId = driverId }, _unitOfWork.Transaction);

        // failse trip status if no driver was found
        public Task<int?> TryFailMatchingAsync(Guid rideId) =>
            _unitOfWork.Connection.QuerySingleOrDefaultAsync<int?>($"""
                UPDATE dbo.Trips
                SET Status = '{nameof(TripStatus.NoDriverFound)}', Version = Version + 1
                OUTPUT inserted.Version
                WHERE RideId = @RideId AND Status = '{nameof(TripStatus.AwaitingDriver)}'
                """, new { RideId = rideId }, _unitOfWork.Transaction);
    }
}

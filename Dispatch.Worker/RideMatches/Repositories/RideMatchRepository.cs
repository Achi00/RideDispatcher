using Dapper;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace Dispatch.Worker.RideMatches.Repositories
{
    public sealed class RideMatchRepository : IRideMatchRepository
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IDbConnectionFactory _connectionFactory;

        public RideMatchRepository(IUnitOfWork unitOfWork, IDbConnectionFactory connectionFactory)
        {
            _unitOfWork = unitOfWork;
            _connectionFactory = connectionFactory;
        }
        public Task AddAsync(RideMatch match) =>
            _unitOfWork.Connection.ExecuteAsync("""
                INSERT INTO dbo.RideMatches (RideId, RiderId, PickupLat, PickupLng, Status, Deadline, TripVersion)
                VALUES (@RideId, @RiderId, @PickupLat, @PickupLng, @Status, @Deadline, @TripVersion)
                """,
                new
                {
                    match.RideId,
                    match.RiderId,
                    match.PickupLat,
                    match.PickupLng,
                    Status = match.Status.ToString(),
                    match.Deadline,
                    match.TripVersion
                }, _unitOfWork.Transaction);

        public async Task<EndedMatch?> TryCancelAsync(Guid rideId, int version)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Cancelled)}', CurrentDriverId = NULL, OfferExpiresAt = NULL, TripVersion = @Version, UpdatedAt = SYSUTCDATETIME()
                OUTPUT inserted.RideId, deleted.CurrentDriverId AS DriverId, deleted.Status AS PreviousStatus
                WHERE RideId = @RideId
                  AND Status IN ('{nameof(RideMatchStatus.Searching)}', '{nameof(RideMatchStatus.Offered)}', '{nameof(RideMatchStatus.Matched)}')
                  AND TripVersion < @Version
                """;

            return await _unitOfWork.Connection.QuerySingleOrDefaultAsync<EndedMatch>(sql, new { RideId = rideId, Version = version }, _unitOfWork.Transaction);
        }
        // marks ride match expired if deadline already passed
        // sets current driver id as null
        // checks Deadline column
        // global ride match deadline, no new driver offer will be sent after deadline
        // if null nothing changed
        // driverId = null was status 'Searching'
        // driverId had value? cleanup cause deadline passed
        public async Task<EndedMatch?> TryFailExpiredAsync(Guid rideId)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Failed)}', CurrentDriverId = NULL, OfferExpiresAt = NULL, UpdatedAt = SYSUTCDATETIME()
                OUTPUT inserted.RideId, deleted.CurrentDriverId AS DriverId
                WHERE RideId = @RideId
                  AND Status IN ('{nameof(RideMatchStatus.Searching)}', '{nameof(RideMatchStatus.Offered)}')
                  AND Deadline <= SYSUTCDATETIME()
                """;

            return await _unitOfWork.Connection.QuerySingleOrDefaultAsync<EndedMatch>(sql, new { RideId = rideId }, _unitOfWork.Transaction);
        }

        // returns the driver whose offer expired, or null if the match already moved on
        // checks OfferExpiresAt column, returns driver offer which just expired
        // per driver time, if deadline still not passed new driver will be offered
        // OfferExpiresAt single time per driver, multiple per RideMatches
        // returns driver
        public async Task<string?> TryExpireOfferAsync(Guid rideId)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Searching)}',
                    CurrentDriverId = NULL, OfferExpiresAt = NULL, UpdatedAt = SYSUTCDATETIME()
                OUTPUT deleted.CurrentDriverId
                WHERE RideId = @RideId
                  AND Status = '{nameof(RideMatchStatus.Offered)}'
                  AND OfferExpiresAt <= SYSUTCDATETIME()
                """;

            return await _unitOfWork.Connection.QuerySingleOrDefaultAsync<string?>(sql, new { RideId = rideId }, _unitOfWork.Transaction);
        }


        // reads RideMatch with passed ride id, used to validate if this ride match instance was already offered to driver
        // read outside any transaction: own short-lived connection
        public async Task<RideMatch?> GetAsync(Guid rideId)
        {
            // create seperate connection, dont use unit of work connection to leave grpc call outside
            // UnitOfWork.Connection throws until a transaction
            await using var connection = _connectionFactory.CreateConnection();

            return await connection.QuerySingleOrDefaultAsync<RideMatch>("""
                SELECT RideId, RiderId, PickupLat, PickupLng, Status, CurrentDriverId,
                       OfferExpiresAt, Deadline, TripVersion
                FROM dbo.RideMatches
                WHERE RideId = @RideId
                """, new { RideId = rideId });
        }

        // marks ride match as offered because it was already sent to driver only if it has correct status already
        public async Task<bool> TryMarkOfferedAsync(Guid rideId, string driverId, DateTime expiresAt)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Offered)}', CurrentDriverId = @DriverId,
                    OfferExpiresAt = @ExpiresAt, UpdatedAt = SYSUTCDATETIME()
                WHERE RideId = @RideId AND Status = '{nameof(RideMatchStatus.Searching)}'
                """;

            return await _unitOfWork.Connection.ExecuteAsync(sql,
                new { RideId = rideId, DriverId = driverId, ExpiresAt = expiresAt }, _unitOfWork.Transaction) == 1;
        }

        // try match driver where status is offerec and expiration + grace period has not passed yet
        // indexed lookup to check if driver already matched, if exists refuse
        public async Task<bool> TryMatchDriverAsync(Guid rideId, string driverId)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Matched)}', UpdatedAt = SYSUTCDATETIME()
                WHERE RideId = @RideId AND Status = '{nameof(RideMatchStatus.Offered)}' 
                    AND CurrentDriverId = @DriverId 
                    AND OfferExpiresAt > DATEADD(SECOND, -2, SYSUTCDATETIME())
                    AND NOT EXISTS (SELECT 1 FROM dbo.RideMatches
                        WHERE CurrentDriverId = @DriverId AND Status = 'Matched')
                """;

            return await _unitOfWork.Connection.ExecuteAsync(sql, new { RideId = rideId, DriverId = driverId }, _unitOfWork.Transaction) == 1;
        }

        // tryes to marks RideMatches as status Searching again in case driver declines status Offered RideMatches, so it can be offered to other drivers afterwards
        public async Task<bool> TryMarkSearchingAgainAsync(Guid rideId, string driverId)
        {
            const string sql = $"""
                UPDATE dbo.RideMatches
                SET Status = '{nameof(RideMatchStatus.Searching)}', CurrentDriverId = NULL, OfferExpiresAt = NULL, UpdatedAt = SYSUTCDATETIME()
                WHERE RideId = @RideId AND Status = '{nameof(RideMatchStatus.Offered)}' AND CurrentDriverId=@DriverId
                """;

            return await _unitOfWork.Connection.ExecuteAsync(sql, new { RideId = rideId, DriverId = driverId }, _unitOfWork.Transaction) == 1;
        }
    }
}

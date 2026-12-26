using Dapper;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace Dispatch.Worker.RideMatches.Repositories
{
    // comunicates with OfferAttempts table, used to track what trip was offered to which driver, avoid to offer same driver again
    public sealed class OfferAttemptRepository : IOfferAttemptRepository
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IDbConnectionFactory _connectionFactory;

        public OfferAttemptRepository(IUnitOfWork unitOfWork, IDbConnectionFactory connectionFactory)
        {
            _unitOfWork = unitOfWork;
            _connectionFactory = connectionFactory;
        }

        public Task AddAsync(OfferAttempt offerAttempt)
        {
            return _unitOfWork.Connection.ExecuteAsync("""
                INSERT INTO dbo.OfferAttempts (RideId, DriverId, OfferedAt, ExpiresAt, Outcome, RespondedAt)
                VALUES (@RideId, @DriverId, @OfferedAt, @ExpiresAt, @Outcome, @RespondedAt)
                """,
                new { offerAttempt.RideId, offerAttempt.DriverId, offerAttempt.OfferedAt, offerAttempt.ExpiresAt, offerAttempt.Outcome, offerAttempt.RespondedAt },
                _unitOfWork.Transaction);
        }

        // will need lookups frequently, will use hashet
        // runs on seperate connection and not on unit of work connection
        public async Task<HashSet<string>> GetTriedDriverIdsAsync(Guid rideId)
        {
            await using var connection = _connectionFactory.CreateConnection();

            var ids = await connection.QueryAsync<string>("""
                SELECT DriverId from dbo.OfferAttempts
                WHERE RideId = @RideId
                """, new { RideId = rideId });

            return ids.ToHashSet();
        }

        // update outcome on existing OfferAttempts
        public Task SetOutcomeAsync(Guid rideId, string driverId, OfferOutcome outcome)
        {
            return _unitOfWork.Connection.ExecuteAsync("""
                UPDATE dbo.OfferAttempts
                SET Outcome = @Outcome, RespondedAt = SYSUTCDATETIME()
                WHERE RideId = @RideId AND DriverId = @DriverId AND Outcome IS NULL
                """, new { RideId = rideId, DriverId = driverId, Outcome = outcome.ToString() }, _unitOfWork.Transaction);
        }
    }
}

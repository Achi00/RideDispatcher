using Confluent.Kafka;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using StackExchange.Redis;

namespace Dispatch.Worker.RideMatches.Services
{
    public sealed class OfferExpirer
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideMatchRepository _rideMatchRepository;
        private readonly IOfferAttemptRepository _offerAttemptsRepository;
        private readonly IDriverReservations _driverReservations;
        private readonly IOutboxRepository _outboxRepository;
        private readonly ILogger<OfferExpirer> _logger;


        public OfferExpirer(IOutboxRepository outboxRepository, IRideMatchRepository rideMatchRepository, IUnitOfWork unitOfWork, IOfferAttemptRepository offerAttemptsRepository, IDriverReservations driverReservations, ILogger<OfferExpirer> logger)
        {
            _outboxRepository = outboxRepository;
            _rideMatchRepository = rideMatchRepository;
            _unitOfWork = unitOfWork;
            _offerAttemptsRepository = offerAttemptsRepository;
            _driverReservations = driverReservations;
            _logger = logger;
        }

        public async Task<bool> ExpireAsync(Guid rideId, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            var driverId = await _rideMatchRepository.TryExpireOfferAsync(rideId);

            if (string.IsNullOrWhiteSpace(driverId))
            {
                return false;
            }

            // update outcome in offer attempt
            await _offerAttemptsRepository.SetOutcomeAsync(rideId, driverId, OfferOutcome.TimedOut);
            await _unitOfWork.CommitAsync(ct);

            // release driver reservation in redis
            await _driverReservations.ReleaseAsync(driverId, rideId);

            _logger.LogInformation("Offer for ride {RideId} to {DriverId} expired", rideId, driverId);

            return true;
        }
    }
}

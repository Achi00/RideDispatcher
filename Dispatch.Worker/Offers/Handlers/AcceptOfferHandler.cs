using Dispatch.Worker.Offers.Commands;
using Dispatch.Worker.Offers.Enums;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Setup.Kafka;
using StackExchange.Redis;
using System.Text.Json;

namespace Dispatch.Worker.Offers.Handlers
{
    public class AcceptOfferHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideMatchRepository _rideMatchRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly IOfferAttemptRepository _offerAttemptRepository;
        private readonly IDriverReservations _driverReservations;
        private readonly TimeProvider _timeProvider;
        private readonly ILogger<AcceptOfferHandler> _logger;

        public AcceptOfferHandler(IUnitOfWork unitOfWork, IRideMatchRepository rideMatchRepository, IOutboxRepository outboxRepository, IOfferAttemptRepository offerAttemptRepository, ILogger<AcceptOfferHandler> logger, TimeProvider timeProvider, IDriverReservations driverReservations)
        {
            _unitOfWork = unitOfWork;
            _rideMatchRepository = rideMatchRepository;
            _outboxRepository = outboxRepository;
            _offerAttemptRepository = offerAttemptRepository;
            _logger = logger;
            _timeProvider = timeProvider;
            _driverReservations = driverReservations;
        }

        public async Task<OfferResponseResult> HandleAsync(Guid rideId, AcceptOffer command, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            // if match did not happend
            if (!await _rideMatchRepository.TryMatchDriverAsync(rideId, command.DriverId))
            {
                // returns RideMatch? -> boolian if not null
                var exists = await _rideMatchRepository.GetAsync(rideId) is not null;
                return exists ? OfferResponseResult.NoLongerAvailable : OfferResponseResult.NotFound;
            }

            // mark offer outcome as accepted
            await _offerAttemptRepository.SetOutcomeAsync(rideId, command.DriverId, OfferOutcome.Accepted);

            var evt = new DriverAssigned(Guid.NewGuid(), rideId, command.DriverId, _timeProvider.GetUtcNow());

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = evt.EventId,
                Topic = Topics.DispatchEvents,
                MessageKey = rideId.ToString(),
                Type = nameof(DriverAssigned),
                Payload = JsonSerializer.Serialize(evt)
            });

            await _unitOfWork.CommitAsync(ct);

            try
            {
                // busy first, then release
                // driver never looks free in between
                await _driverReservations.MarkBusyAsync(command.DriverId, rideId);
                await _driverReservations.ReleaseAsync(command.DriverId, rideId);
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                _logger.LogWarning(ex, "Ride {RideId} matched, but Redis update failed for {DriverId}; reconciler will repair it",
                    rideId, command.DriverId);
            }

            _logger.LogInformation("Ride {RideId} matched with {DriverId}", rideId, command.DriverId);

            return OfferResponseResult.Done;
        }
    }
}

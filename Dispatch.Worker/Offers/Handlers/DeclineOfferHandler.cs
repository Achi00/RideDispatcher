using Dispatch.Worker.Channels;
using Dispatch.Worker.Offers.Commands;
using Dispatch.Worker.Offers.Enums;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup;
using System.Text.Json;

namespace Dispatch.Worker.Offers.Handlers
{
    public sealed class DeclineOfferHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideMatchRepository _rideMatchRepository;
        private readonly IOfferAttemptRepository _offerAttemptRepository;
        private readonly IDriverReservations _driverReservations;
        private readonly IOfferSignal _offerSignal;
        private readonly ILogger<DeclineOfferHandler> _logger;

        public DeclineOfferHandler(IUnitOfWork unitOfWork, IRideMatchRepository rideMatchRepository, IOfferAttemptRepository offerAttemptRepository, ILogger<DeclineOfferHandler> logger, IDriverReservations driverReservations, IOfferSignal offerSignal)
        {
            _unitOfWork = unitOfWork;
            _rideMatchRepository = rideMatchRepository;
            _offerAttemptRepository = offerAttemptRepository;
            _logger = logger;
            _driverReservations = driverReservations;
            _offerSignal = offerSignal;
        }

        public async Task<OfferResponseResult> HandleAsync(Guid rideId, DeclineOffer command, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _rideMatchRepository.TryMarkSearchingAgainAsync(rideId, command.DriverId))
            {
                // check in ridematch if this offer is still availeble or not to return matching OfferResponseResult NotFound/NoLongerAvailable
                var exists = await _rideMatchRepository.GetAsync(rideId) is not null;
                return exists ? OfferResponseResult.NoLongerAvailable : OfferResponseResult.NotFound;
            }

            // mark offer outcome as declined
            await _offerAttemptRepository.SetOutcomeAsync(rideId, command.DriverId, OfferOutcome.Declined);

            // logically no one will consume this event so cant see point why I should publish it..
            // create event for outbox
            //var evt = new DriverDeclined(Guid.NewGuid(), rideId, command.DriverId, DateTimeOffset.UtcNow);

            //await _outboxRepository.AddAsync(new OutboxMessage
            //{
            //    MessageId = evt.EventId,
            //    Topic = Topics.DispatchEvents,
            //    MessageKey = rideId.ToString(),
            //    Type = nameof(DriverDeclined),
            //    Payload = JsonSerializer.Serialize(evt)
            //});

            await _unitOfWork.CommitAsync(ct);

            // release reservation in redis
            await _driverReservations.ReleaseAsync(command.DriverId, rideId);

            // signal to channel
            _offerSignal.Request(rideId);

            _logger.LogInformation("Ride {RideId} was declined by {DriverId}", rideId, command.DriverId);

            return OfferResponseResult.Done;
        }
    }
}

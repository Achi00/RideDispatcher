using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;
using System.Text.Json;

namespace Dispatch.Worker.RideMatches.Services
{
    public sealed class MatchFailer : IMatchFailer
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideMatchRepository _rideMatchRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly IDriverReservations _reservations;
        private readonly IOfferAttemptRepository _offerAttemptRepository;
        private readonly TimeProvider _timeProvider;

        public MatchFailer(IUnitOfWork unitOfWork, IRideMatchRepository rideMatchRepository, IOutboxRepository outboxRepository, IDriverReservations reservations, IOfferAttemptRepository offerAttemptRepository, TimeProvider timeProvider)
        {
            _unitOfWork = unitOfWork;
            _rideMatchRepository = rideMatchRepository;
            _outboxRepository = outboxRepository;
            _reservations = reservations;
            _offerAttemptRepository = offerAttemptRepository;
            _timeProvider = timeProvider;
        }

        public async Task FailAsync(Guid rideId, string reason, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            // tryes to mark ride as expired if time is up and ride status is Searching or Offered, if holds current Driver Id value, cleans it up
            var ended = await _rideMatchRepository.TryFailExpiredAsync(rideId);
            if (ended is null)
            {
                return;
            }

            // if driver id still exists count as offer attempt
            if (ended.DriverId is not null)
            {
                await _offerAttemptRepository.SetOutcomeAsync(rideId, ended.DriverId, OfferOutcome.Cancelled);
            }

            var evt = new MatchFailed(Guid.NewGuid(), rideId, reason, _timeProvider.GetUtcNow());
            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = evt.EventId,
                Topic = Topics.DispatchEvents,
                MessageKey = rideId.ToString(),
                Type = nameof(MatchFailed),
                Payload = JsonSerializer.Serialize(evt)
            });

            await _unitOfWork.CommitAsync(ct);

            if (ended.DriverId is not null)
            {
                await _reservations.ReleaseAsync(ended.DriverId, rideId);
            }
        }
    }
}

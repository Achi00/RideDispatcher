using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Interfaces;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Trips;
using System.Text.Json;

namespace Dispatch.Worker.Trips.Handlers
{
    public sealed class TripCancelledHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly IRideMatchRepository _matchRepository;
        private readonly IOfferAttemptRepository _offerAttemptsRepository;
        private readonly IDriverReservations _reservations;
        private readonly ILogger<TripCancelledHandler> _logger;
        private readonly TimeProvider _timeProvider;

        public TripCancelledHandler(
            IUnitOfWork unitOfWork,
            IInboxRepository inboxRepository,
            IRideMatchRepository matchRepository,
            ILogger<TripCancelledHandler> logger,
            IOfferAttemptRepository offerAttemptsRepository,
            IOutboxRepository outboxRepository,
            IDriverReservations reservations,
            TimeProvider timeProvider)
        {
            _inboxRepository = inboxRepository;
            _unitOfWork = unitOfWork;
            _matchRepository = matchRepository;
            _logger = logger;
            _offerAttemptsRepository = offerAttemptsRepository;
            _outboxRepository = outboxRepository;
            _reservations = reservations;
            _timeProvider = timeProvider;
        }

        private const string Consumer = "dispatch-service.trip-cancelled";
        // handles driver status Offered and Matched differently, cause both have different valies in db and redis, needed to correcly update state and clear reservation
        public async Task HandleAsync(Guid messageId, TripCancelled evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                // duplicate
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                return;
            }

            var cancelled = await _matchRepository.TryCancelAsync(evt.RideId, evt.Version);

            if (cancelled is null)
            {
                _logger.LogInformation("Match for ride {RideId} not cancellable (already terminal or newer version), ignoring", evt.RideId);
                await _unitOfWork.CommitAsync(ct);
                return;
            }

            if (cancelled.DriverId is not null)
            {
                switch (cancelled.PreviousStatus)
                {
                    case RideMatchStatus.Offered:
                        // driver was being asked, set outcome and publish to outbox
                        await _offerAttemptsRepository.SetOutcomeAsync(cancelled.RideId, cancelled.DriverId!, OfferOutcome.Cancelled);
                        await AddDriverEventAsync(cancelled.DriverId!, new OfferWithdrawn(
                            EventId: Guid.NewGuid(), RideId: cancelled.RideId, DriverId: cancelled.DriverId!,
                            Reason: "Ride cancelled", WithdrawnAt: _timeProvider.GetUtcNow()));
                        break;

                    case RideMatchStatus.Matched:
                        // driver had accepted and is on the way, attempt stays Accepted, publish to outbox
                        await AddDriverEventAsync(cancelled.DriverId!, new DriverUnassigned(
                            EventId: Guid.NewGuid(), RideId: cancelled.RideId, DriverId: cancelled.DriverId!,
                            Reason: "Ride cancelled", UnassignedAt: _timeProvider.GetUtcNow()));
                        break;

                    // or still searching, no driver involved
                }
            }


            await _unitOfWork.CommitAsync(ct);

            // release reservetion from redis based on incoming event, busy or reservation
            switch (cancelled.PreviousStatus)
            {
                case RideMatchStatus.Offered:
                    await _reservations.ReleaseAsync(cancelled.DriverId!, cancelled.RideId);
                    break;
                case RideMatchStatus.Matched:
                    await _reservations.ClearBusyAsync(cancelled.DriverId!, cancelled.RideId);
                    break;
            }

            _logger.LogInformation("Matching cancelled for ride {RideId} (was {PreviousStatus}), driver {DriverId}",
                evt.RideId, cancelled.PreviousStatus, cancelled.DriverId ?? "none");
        }

        // simply adds outbox message, gets 2 event types: OfferWithdrawn and DriverUnassigned
        // MessageKey is driverId because it is processed per driver not rideId in driver-offers
        private Task AddDriverEventAsync<T>(string driverId, T evt) where T : IEvent =>
            _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = evt.EventId,
                Topic = Topics.DriverOffers,
                MessageKey = driverId,
                Type = typeof(T).Name,
                Payload = JsonSerializer.Serialize(evt)
            });
    }
}

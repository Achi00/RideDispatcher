using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Trips;
using System.Text.Json;
using Trips.Worker.Trips.Handlers.Interfaces;

namespace Trips.Worker.Trips.Handlers
{
    // small orcestrator
    // inbox checks if it have seen this message, small state mcahing checks if this change (cancellation) is allowed right now
    // outbox message TripCancelled
    public sealed class RideCancelledHandler : IEventHandler<RideCancelled>
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly ITripRepository _tripRepository;
        private readonly ILogger<RideCancelledHandler> _logger;
        private readonly TimeProvider _timeProvider;

        public RideCancelledHandler(
            IUnitOfWork unitOfWork,
            IInboxRepository inboxRepository,
            IOutboxRepository outboxRepository,
            ITripRepository tripRepository,
            ILogger<RideCancelledHandler> logger,
            TimeProvider timeProvider)
        {
            _unitOfWork = unitOfWork;
            _inboxRepository = inboxRepository;
            _outboxRepository = outboxRepository;
            _tripRepository = tripRepository;
            _logger = logger;
            _timeProvider = timeProvider;
        }
        public static string Consumer => "trip-service.ride-cancelled";

        public async Task HandleAsync(Guid messageId, RideCancelled evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                // duplicate
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                return;
            }

            // cancellable only if ride status is "AwaitingDriver"
            var version = await _tripRepository.TryCancelAsync(evt.RideId);

            if (version is null)
            {
                _logger.LogInformation("Trip {RideId} not cancellable (already terminal), ignoring", evt.RideId);
                // keep inbox row, this message was handled
                await _unitOfWork.CommitAsync(ct);
                return;
            }

            var cancelled = new TripCancelled(
                EventId: Guid.NewGuid(),
                RideId: evt.RideId,
                Version: version.Value,
                CancelledAt: _timeProvider.GetUtcNow().UtcDateTime
            );

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = cancelled.EventId,
                Topic = Topics.TripEvents,
                MessageKey = evt.RideId.ToString(),
                Type = nameof(TripCancelled),
                Payload = JsonSerializer.Serialize(cancelled)
            });

            await _unitOfWork.CommitAsync(ct);

            _logger.LogInformation("Trip {RideId} cancelled, version {Version}", evt.RideId, version.Value);
        }
    }
}

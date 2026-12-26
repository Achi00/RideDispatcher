using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Trips;
using System.Text.Json;
using Trips.Worker.Trips.Handlers.Interfaces;

namespace Trips.Worker.Trips.Handlers
{
    public sealed class MatchFailedHandler : IEventHandler<MatchFailed>
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly ITripRepository _tripRepository;
        private readonly ILogger<MatchFailedHandler> _logger;
        public MatchFailedHandler(IUnitOfWork unitOfWork, IInboxRepository inboxRepository, IOutboxRepository outboxRepository, ITripRepository tripRepository, ILogger<MatchFailedHandler> logger)
        {
            _unitOfWork = unitOfWork;
            _inboxRepository = inboxRepository;
            _outboxRepository = outboxRepository;
            _tripRepository = tripRepository;
            _logger = logger;
        }
        public static string Consumer => "trip-service.match-failed";

        public async Task HandleAsync(Guid messageId, MatchFailed evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                // duplicate
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                return;
            }

            var version = await _tripRepository.TryFailMatchingAsync(evt.RideId);

            if (version is null)
            {
                _logger.LogInformation("Trip {RideId} not Failable (already failed), ignoring", evt.RideId);
                await _unitOfWork.CommitAsync(ct);
                return;
            }

            var failed = new TripMatchFailed(
                Guid.NewGuid(),
                evt.RideId,
                evt.Reason,
                version.Value,
                evt.FailedAt
            );

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = failed.EventId,
                Topic = Topics.TripEvents,
                MessageKey = evt.RideId.ToString(),
                Type = nameof(TripMatchFailed),
                Payload = JsonSerializer.Serialize(failed)
            });

            await _unitOfWork.CommitAsync(ct);

            _logger.LogInformation("Trip {RideId} match failed, version {Version}", evt.RideId, version.Value);
        }
    }
}

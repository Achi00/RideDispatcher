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
    public sealed class RideRequestedHandler : IEventHandler<RideRequested>
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly ITripRepository _tripRepository;
        private readonly ILogger<RideRequestedHandler> _logger;
        private readonly TimeProvider _timeProvider;

        public RideRequestedHandler(
            IUnitOfWork unitOfWork,
            IInboxRepository inboxRepository,
            IOutboxRepository outboxRepository,
            ITripRepository tripRepository,
            ILogger<RideRequestedHandler> logger,
            TimeProvider timeProvider)
        {
            _unitOfWork = unitOfWork;
            _inboxRepository = inboxRepository;
            _outboxRepository = outboxRepository;
            _tripRepository = tripRepository;
            _logger = logger;
            _timeProvider = timeProvider;
        }
        // consumer name is per handler with "." seperator
        public static string Consumer => "trip-service.ride-requested";

        public async Task HandleAsync(Guid messageId, RideRequested evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                // scope disposal rolls the transaction back
                return;
            }

            await _tripRepository.CreateTripAsync(new Trip
            {
                RideId = evt.RideId,
                RiderId = evt.RiderId,
                PickupLat = evt.PickupLat,
                PickupLng = evt.PickupLng,
                Status = TripStatus.AwaitingDriver,
                RequestedAt = evt.RequestedAt.UtcDateTime,
                // version is counter for each trip, to track how many changes it has gone through, all starts as 1
                Version = 1
            });

            // create trip event
            var created = new TripCreated(
                // its own identity, not the incoming message-id, newly created here!!!
                EventId: Guid.NewGuid(),
                RideId: evt.RideId,
                RiderId: evt.RiderId,
                PickupLat: evt.PickupLat,
                PickupLng: evt.PickupLng,
                DestinationLat: evt.DestinationLat,
                DestinationLng: evt.DestinationLng,
                // version is counter for each trip, to track how many changes it has gone through, all starts as 1
                Version: 1,
                CreatedAt: _timeProvider.GetUtcNow()
            );

            // passing created trip event to outbox not ride event!!!
            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = created.EventId,
                Topic = Topics.TripEvents,
                MessageKey = evt.RideId.ToString(),
                Type = nameof(TripCreated),
                Payload = JsonSerializer.Serialize(created)
            });

            await _unitOfWork.CommitAsync(ct);

            _logger.LogInformation("Trip created for ride {RideId}", evt.RideId);
        }
    }
}

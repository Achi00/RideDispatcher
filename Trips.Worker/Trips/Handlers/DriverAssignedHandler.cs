using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Trips;
using System.Text.Json;
using Trips.Worker.Trips.Handlers.Interfaces;

namespace Trips.Worker.Trips.Handlers
{
    public sealed class DriverAssignedHandler : IEventHandler<DriverAssigned>
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly ITripRepository _tripRepository;
        private readonly ILogger<DriverAssignedHandler> _logger;

        public DriverAssignedHandler(IUnitOfWork unitOfWork, IInboxRepository inboxRepository, IOutboxRepository outboxRepository, ITripRepository tripRepository, ILogger<DriverAssignedHandler> logger)
        {
            _unitOfWork = unitOfWork;
            _inboxRepository = inboxRepository;
            _outboxRepository = outboxRepository;
            _tripRepository = tripRepository;
            _logger = logger;
        }

        public static string Consumer => "trip-service.driver-assigned";

        public async Task HandleAsync(Guid messageId, DriverAssigned evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                // duplicate
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                return;
            }

            var version = await _tripRepository.TryAssignDriverAsync(evt.RideId, evt.DriverId);

            if (version is null)
            {
                _logger.LogInformation("Trip {RideId} not assignable (already assigned), ignoring", evt.RideId);
                // keep inbox row, this message was handled
                await _unitOfWork.CommitAsync(ct);
                return;
            }

            var assigned = new TripDriverAssigned(
                EventId: Guid.NewGuid(),
                RideId: evt.RideId,
                DriverId: evt.DriverId,
                Version: version.Value,
                AssignedAt: evt.AssignedAt);

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = assigned.EventId,
                Topic = Topics.TripEvents,
                MessageKey = evt.RideId.ToString(),
                Type = nameof(TripDriverAssigned),
                Payload = JsonSerializer.Serialize(assigned)
            });

            await _unitOfWork.CommitAsync(ct);

            _logger.LogInformation("Trip {RideId} assigned to {DriverId}, version {Version}", evt.RideId, evt.DriverId, version.Value);
        }
    }
}

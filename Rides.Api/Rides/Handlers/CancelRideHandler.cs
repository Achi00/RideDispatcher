using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Kafka;
using Rides.Api.Rides.Commands;
using Rides.Api.Rides.Repositories;
using System.Text.Json;

namespace Rides.Api.Rides.Handlers
{
    public class CancelRideHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideRepository _rideRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly TimeProvider _timeProvider;

        public CancelRideHandler(IUnitOfWork unitOfWork, IRideRepository rideRepository, IOutboxRepository outboxRepository, TimeProvider timeProvider)
        {
            _outboxRepository = outboxRepository;
            _rideRepository = rideRepository;
            _unitOfWork = unitOfWork;
            _timeProvider = timeProvider;
        }
        public async Task<bool> HandleAsync(Guid rideId, CancelRide command, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _rideRepository.TryCancelAsync(rideId, command.RiderId))
            {
                return false;
            }

            var evt = new RideCancelled(Guid.NewGuid(), rideId, command.RiderId, _timeProvider.GetUtcNow());

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = evt.EventId,
                Topic = Topics.RideEvents,
                MessageKey = rideId.ToString(),
                Type = nameof(RideCancelled),
                Payload = JsonSerializer.Serialize(evt)
            });

            await _unitOfWork.CommitAsync(ct);

            return true;
        }
    }
}

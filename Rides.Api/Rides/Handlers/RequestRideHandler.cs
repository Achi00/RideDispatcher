using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Kafka;
using Rides.Api.Rides.Commands;
using Rides.Api.Rides.Enums;
using Rides.Api.Rides.Models;
using Rides.Api.Rides.Repositories;
using System.Text;
using System.Text.Json;

namespace Rides.Api.Rides.Handlers
{
    public sealed class RequestRideHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideRepository _rideRepository;
        private readonly IOutboxRepository _outboxRepository;
        private readonly TimeProvider _timeProvider;

        // checks for outbox message before publishing
        // less than 1MB, safe margin for overhead
        const int MaxSizeInBytes = 900 * 1024;

        public RequestRideHandler(IUnitOfWork unitOfWork, IRideRepository rideRepository, IOutboxRepository outboxRepository, TimeProvider timeProvider)
        {
            _outboxRepository = outboxRepository;
            _rideRepository = rideRepository;
            _unitOfWork = unitOfWork;
            _timeProvider = timeProvider;
        }

        public async Task<Guid> HandleAsync(RequestRide command, CancellationToken ct)
        {
            var now = _timeProvider.GetUtcNow();

            var ride = new Ride
            {
                Id = Guid.NewGuid(),
                RiderId = command.RiderId,
                PickupLat = command.PickupLat,
                PickupLng = command.PickupLng,
                DestinationLat = command.DestinationLat,
                DestinationLng = command.DestinationLng,
                Status = RideStatus.Requested,
                RequestedAt = now.UtcDateTime
            };

            // event model wich carries ride entity
            var evt = new RideRequested(
                EventId: Guid.NewGuid(),
                RideId: ride.Id,
                RiderId: ride.RiderId,
                PickupLat: ride.PickupLat,
                PickupLng: ride.PickupLng,
                DestinationLat: ride.DestinationLat,
                DestinationLng: ride.DestinationLng,
                RequestedAt: new DateTimeOffset(now.UtcDateTime));

            // whole operation should be single transaction
            await _unitOfWork.BeginAsync(ct);

            await _rideRepository.CreateRide(ride);

            string payload = JsonSerializer.Serialize(evt);
            int payloadByteSize = Encoding.UTF8.GetByteCount(payload);
            // check payload size
            if (payloadByteSize > MaxSizeInBytes)
            {
                throw new InvalidOperationException($"Payload size ({payloadByteSize} bytes) exceeds the 1 MB limit.");
            }

            await _outboxRepository.AddAsync(new OutboxMessage
            {
                MessageId = evt.EventId,
                Topic = Topics.RideEvents,
                MessageKey = ride.Id.ToString(),
                Type = nameof(RideRequested),
                Payload = payload
            });

            await _unitOfWork.CommitAsync(ct);

            return ride.Id;
        }
    }
}

using Confluent.Kafka;
using Dispatch.Worker.Channels;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Locations;
using RideHailing.Contracts.Trips;

namespace Dispatch.Worker.Trips.Handlers
{
    // handles reads and logs, no need to process message here
    public sealed class TripCreatedHandler
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IInboxRepository _inboxRepository;
        private readonly IRideMatchRepository _matchRepository;
        private readonly ILogger<TripCreatedHandler> _logger;
        private readonly IOfferSignal _offerSignal;
        private readonly IOptionsMonitor<DispatchOptions> _dispatchOptions;

        public TripCreatedHandler(
            DriverLocator.DriverLocatorClient locator,
            IUnitOfWork unitOfWork,
            IInboxRepository inboxRepository,
            IRideMatchRepository matchRepository,
            ILogger<TripCreatedHandler> logger,
            IOfferSignal offerSignal,
            IOptionsMonitor<DispatchOptions> dispatchOptions)
        {
            _unitOfWork = unitOfWork;
            _inboxRepository = inboxRepository;
            _matchRepository = matchRepository;
            _logger = logger;
            _offerSignal = offerSignal;
            _dispatchOptions = dispatchOptions;
        }

        private const string Consumer = "dispatch-service.trip-created";

        public async Task HandleAsync(Guid messageId, TripCreated evt, CancellationToken ct)
        {
            await _unitOfWork.BeginAsync(ct);

            if (!await _inboxRepository.TryAddAsync(new InboxMessage(messageId, Consumer)))
            {
                // duplicate
                _logger.LogInformation("Duplicate {MessageId} for ride {RideId}, skipping", messageId, evt.RideId);
                return;
            }

            // add new ride match
            await _matchRepository.AddAsync(new RideMatch
            {
                RideId = evt.RideId,
                RiderId = evt.RiderId,
                PickupLat = evt.PickupLat,
                PickupLng = evt.PickupLng,
                Status = RideMatchStatus.Searching,
                Deadline = evt.CreatedAt.UtcDateTime.Add(_dispatchOptions.CurrentValue.MatchTimeout),
                TripVersion = evt.Version
            });

            await _unitOfWork.CommitAsync(ct);
            // send through channle only after commit
            _offerSignal.Request(evt.RideId);

            _logger.LogInformation("Matching started for ride {RideId}", evt.RideId);
        }
    }
}

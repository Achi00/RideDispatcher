using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Locations;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Setup.Kafka;
using StackExchange.Redis;
using System.Text.Json;

namespace Dispatch.Worker.RideMatches.Services
{
    public sealed class OfferMaker
    {
        private readonly IUnitOfWork _unitOfWork;
        private readonly IRideMatchRepository _rideMatchRepository;
        private readonly IOfferAttemptRepository _offerAttemptRepository;
        // local interface instead of gprc generated type
        private readonly IDriverLocator _driverLocatorClient;
        private readonly IOutboxRepository _outboxRepository;
        private readonly IDriverReservations _reservations;
        private readonly IMatchFailer _matchFailer;
        private readonly ILogger<OfferMaker> _logger;
        private readonly TimeProvider _timeProvider;
        private readonly IOptionsMonitor<DispatchOptions> _dispatchOptions;

        public OfferMaker(
            IUnitOfWork unitOfWork,
            IRideMatchRepository rideMatchRepository,
            IDriverLocator driverLocatorClient,
            IOutboxRepository outboxRepository,
            IMatchFailer matchFailer,
            IOfferAttemptRepository offerAttemptRepository,
            ILogger<OfferMaker> logger,
            IDriverReservations reservations,
            TimeProvider timeProvider,
            IOptionsMonitor<DispatchOptions> dispatchSptions)
        {
            _unitOfWork = unitOfWork;
            _rideMatchRepository = rideMatchRepository;
            _driverLocatorClient = driverLocatorClient;
            _outboxRepository = outboxRepository;
            _matchFailer = matchFailer;
            _offerAttemptRepository = offerAttemptRepository;
            _logger = logger;
            _reservations = reservations;
            _timeProvider = timeProvider;
            _dispatchOptions = dispatchSptions;
        }

        public async Task MakeNextOfferAsync(Guid rideId,CancellationToken ct)
        {
            // check if ride match exists
            var rideMatch = await _rideMatchRepository.GetAsync(rideId);

            // check ride status
            if (rideMatch is null)
            {
                _logger.LogInformation("Ride {RideId} was not found", rideId);
                return;
            }

            if (rideMatch.Status != RideMatchStatus.Searching)
            {
                _logger.LogInformation(
                    "Ride {RideId} has invalid status {Status}. Expected status: {ExpectedStatus}",
                    rideMatch.RideId,
                    rideMatch.Status,
                    RideMatchStatus.Searching);
                return;
            }

            // check deadline
            var now = _timeProvider.GetUtcNow().UtcDateTime;
            if (rideMatch.Deadline <= now)
            {
                // mask as failed
                await _matchFailer.FailAsync(rideId, "Deadline passed", ct);
                return;
            }

            var triedDriverIds = await _offerAttemptRepository.GetTriedDriverIdsAsync(rideId);
            // call FindNearbyDrivers
            var nearby = await _driverLocatorClient.FindNearbyAsync(
                rideMatch.PickupLat, 
                rideMatch.PickupLng, 
                _dispatchOptions.CurrentValue.SearchRadiusKm, 
                _dispatchOptions.CurrentValue.CandidateLimit, 
                ct);

            // already sorted nearest-first; drop drivers this ride was offered to before
            var candidates = nearby.Where(d => !triedDriverIds.Contains(d.DriverId));

            string? reservedDriverId = null;

            foreach (var candidate in candidates)
            {
                // create reservation in redis only if it not exists, like this we avoid sending multiple offers to single driver, avoiding race condition
                // NX PX redis command
                var reserved = await _reservations.TryReserveAsync(
                    candidate.DriverId,
                    rideId,
                    // OfferTimeout + ReservationMargin
                    _dispatchOptions.CurrentValue.OfferTimeout + _dispatchOptions.CurrentValue.ReservationMargin
                );

                if (reserved)
                {
                    reservedDriverId = candidate.DriverId;
                    // stop if we send offer to one driver, by respose it is returned as closest one first
                    break;
                }
            }

            // no free or close driver found
            if (reservedDriverId is null)
            {
                _logger.LogInformation("Ride {RideId}: no untried free driver among {Count} nearby, staying Searching", rideId, nearby.Count);
                return;
            }

            // from here exactly one driver
            var expiresAt = now.Add(_dispatchOptions.CurrentValue.OfferTimeout);
            // asure that no offer will go out of its deadline, doe to retries and search overhear
            if (expiresAt > rideMatch.Deadline)
            {
                expiresAt = rideMatch.Deadline;
            }

            // start transaction after grpc call to avoid row locking
            await _unitOfWork.BeginAsync(ct);

            try
            {
                // try to mark rideMatch as Offered
                if (!await _rideMatchRepository.TryMarkOfferedAsync(rideId, reservedDriverId, expiresAt))
                {
                    _logger.LogInformation("Match {RideId} changed while offering, releasing {DriverId}", rideId, reservedDriverId);
                    // failed to mark as offered, releaseing locks
                    await _reservations.ReleaseAsync(reservedDriverId, rideId);

                    return;
                }
                // INSERT OfferAttempts
                await _offerAttemptRepository.AddAsync(new OfferAttempt
                {
                    DriverId = reservedDriverId,
                    RideId = rideId,
                    ExpiresAt = expiresAt,
                    OfferedAt = now,
                });

                // offering drive event
                var evt = new DriverOffered(
                    Guid.NewGuid(), 
                    rideId, 
                    reservedDriverId, 
                    rideMatch.PickupLat, 
                    rideMatch.PickupLng, 
                    rideMatch.DestinationLat, 
                    rideMatch.DestinationLng,
                    expiresAt);
                
                // insert outbox
                await _outboxRepository.AddAsync(new OutboxMessage
                {
                    MessageId = evt.EventId,
                    Topic = Topics.DriverOffers,
                    MessageKey = reservedDriverId,
                    Type = nameof(DriverOffered),
                    Payload = JsonSerializer.Serialize(evt)
                });

                // commit
                await _unitOfWork.CommitAsync(ct);
            }
            catch (Exception)
            {
                // if anything in this transaction throws release reservation
                await _reservations.ReleaseAsync(reservedDriverId, rideId);
                throw;
            }
            _logger.LogInformation("Offered ride {RideId} to {DriverId}, expires {ExpiresAt:HH:mm:ss}", rideId, reservedDriverId, expiresAt);
        }
    }
}

using DriverSimulator.Channels;
using DriverSimulator.Http;
using DriverSimulator.ResultTypes;
using DriverSimulator.Routing.Commands;
using DriverSimulator.Routing.Models;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using System.Collections.Concurrent;

namespace DriverSimulator.Offers.Services
{
    // randomized responses
    public sealed class OfferResponder
    {
        private readonly DispatchClient _dispatchClient;
        private readonly IDriverCommands _driverCommands;
        private readonly ILogger<OfferResponder> _logger;

        // keep pending offers locally, avoids duplicates removes on withdrawn
        private readonly ConcurrentDictionary<(string DriverId, Guid RideId), CancellationTokenSource> _pending = new();

        public OfferResponder(DispatchClient dispatchClient, ILogger<OfferResponder> logger, IDriverCommands driverCommands)
        {
            _dispatchClient = dispatchClient;
            _logger = logger;
            _driverCommands = driverCommands;
        }

        public void OnOffered(DriverOffered offer)
        {
            var key = (offer.DriverId, offer.RideId);

            var cts = new CancellationTokenSource();

            if (!_pending.TryAdd(key, cts))
            {
                // duplicate delivery
                return;
            }

            // fire and forget
            _ = RespondLaterAsync(offer, cts);
        }
        public void OnWithdrawn(OfferWithdrawn withdrawn)
        {
            // try remove from local dictionaty and fire cantellation token
            if (_pending.TryRemove((withdrawn.DriverId, withdrawn.RideId), out var cts))
            {
                cts.Cancel();
                _logger.LogInformation("{DriverId}: offer for {RideId} withdrawn", withdrawn.DriverId, withdrawn.RideId);
            }
        }

        // randomized responder, accepts or devlines offer on behalf of driver
        private async Task RespondLaterAsync(DriverOffered offer, CancellationTokenSource cts)
        {
            try
            {
                var roll = Random.Shared.Next(100);

                if (roll < 15)
                {
                    // 15% ignore, triggers timeout
                    return;
                }

                // aritificial delay fefor decision, randomized
                await Task.Delay(TimeSpan.FromSeconds(Random.Shared.Next(1, 11)), cts.Token);

                // 65% accept, 20% decline, timeout above
                var accept = roll < 80;

                var status = accept
                    ? await _dispatchClient.AcceptOfferAsync(offer.RideId, offer.DriverId, cts.Token)
                    : await _dispatchClient.DeclineOfferAsync(offer.RideId, offer.DriverId, cts.Token);

                // send command to driver channel
                if (accept && status is OfferActionResult.AcceptedOrDeclined)
                {
                    // send pickup command to driver
                    _driverCommands.Send(new GoToPickup(
                        offer.DriverId,
                        offer.RideId,
                        new GeoPoint(offer.PickupLat, offer.PickupLng)));
                }

                _logger.LogInformation("{DriverId}: {Action} ride {RideId} -> {Status}",
                    offer.DriverId, accept ? "accepted" : "declined", offer.RideId, GetStatusMessage(status));
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex) 
            { 
                _logger.LogWarning(ex, "{DriverId}: response failed", offer.DriverId); 
            }
            finally
            {
                _pending.TryRemove((offer.DriverId, offer.RideId), out _);
                cts.Dispose();
            }
        }
        // helper to return status based on OfferActionResult
        private static string GetStatusMessage(OfferActionResult status) =>
        status switch
        {
            OfferActionResult.AcceptedOrDeclined => "Success",
            OfferActionResult.NotFound => "Not found",
            OfferActionResult.Conflict => "Conflict",
            _ => "Unknown"
        };
    }
}

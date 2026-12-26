using Dispatch.Worker.Channels;
using Dispatch.Worker.RideMatches.Services;

namespace Dispatch.Worker.Workers
{
    public sealed class OfferDispatcherWorker : BackgroundService
    {
        private readonly ILogger<OfferDispatcherWorker> _logger;
        private readonly IOfferSignal _signal;
        private readonly IServiceProvider _scopeFactory;

        public OfferDispatcherWorker(ILogger<OfferDispatcherWorker> logger, IServiceProvider scopeFactory, IOfferSignal signal)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
            _signal = signal;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // read from channel, itterate and make offer to all existing trip/RideMatch
            await foreach (var rideId in _signal.ReadAllAsync(stoppingToken))
            {
                try
                {
                    await using var scope = _scopeFactory.CreateAsyncScope();
                    await scope.ServiceProvider.GetRequiredService<OfferMaker>().MakeNextOfferAsync(rideId, stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning(ex, "Offer attempt failed for ride {RideId}; safety net will retry", rideId);
                }
            }
        }
    }
}

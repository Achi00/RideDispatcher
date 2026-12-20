using Dapper;
using Dispatch.Worker.Channels;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Services;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace Dispatch.Worker.Workers
{
    // worker searches for outdated RideMatches
    // 3 rules
    // get expired ridematches where deadline is passed and status is Searching or Offered
    // 
    public sealed class MatchProgressWorker : BackgroundService
    {
        private readonly IDbConnectionFactory _connectionFactory;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly IOfferSignal _offerSignal;
        private readonly ILogger<MatchProgressWorker> _logger;

        public MatchProgressWorker(
            IDbConnectionFactory connectionFactory,
            IServiceScopeFactory scopeFactory,
            ILogger<MatchProgressWorker> logger,
            IOfferSignal offerSignal)
        {
            _connectionFactory = connectionFactory;
            _scopeFactory = scopeFactory;
            _logger = logger;
            _offerSignal = offerSignal;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    await FailPastDeadlineAsync(stoppingToken);
                    await ExpireOffersAsync(stoppingToken);
                    await RetryStuckSearchingAsync(stoppingToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogError(ex, "Match timeout sweep failed, will retry");
                }
            }
        }

        // select expired RideMatches, call matchFailer per ride
        private async Task FailPastDeadlineAsync(CancellationToken ct)
        {
            IReadOnlyList<Guid> expired;
            await using (var conn = _connectionFactory.CreateConnection())
            {
                expired = (await conn.QueryAsync<Guid>($"""
                            SELECT TOP (100) RideId FROM dbo.RideMatches
                            WHERE Status IN ('{nameof(RideMatchStatus.Searching)}', '{nameof(RideMatchStatus.Offered)}')
                              AND Deadline <= SYSUTCDATETIME()
                            """)).ToList();
            }
            foreach (var rideId in expired)
            {
                await using var scope = _scopeFactory.CreateAsyncScope();
                await scope.ServiceProvider.GetRequiredService<IMatchFailer>().FailAsync(rideId, "Deadline passed", ct);
            }
        }

        private async Task ExpireOffersAsync(CancellationToken ct)
        {
            IReadOnlyList<Guid> expired;
            await using (var conn = _connectionFactory.CreateConnection())
            {
                expired = (await conn.QueryAsync<Guid>($"""
                            SELECT TOP (100) RideId FROM dbo.RideMatches
                            WHERE Status = '{nameof(RideMatchStatus.Offered)}'
                              AND OfferExpiresAt <= SYSUTCDATETIME()
                            """)).ToList();
            }
            foreach (var rideId in expired)
            {
                try
                {
                    await using var scope = _scopeFactory.CreateAsyncScope();
                    var expirer = scope.ServiceProvider.GetRequiredService<OfferExpirer>();

                    if (await expirer.ExpireAsync(rideId, ct))
                    {
                        // write offer to channel
                        _offerSignal.Request(rideId);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning(ex, "Expiring offer failed for ride {RideId}", rideId);
                }
            }
        }

        private async Task RetryStuckSearchingAsync(CancellationToken ct)
        {
            IReadOnlyList<Guid> stuck;
            await using (var conn = _connectionFactory.CreateConnection())
            {
                stuck = (await conn.QueryAsync<Guid>($"""
                            SELECT TOP (100) RideId FROM dbo.RideMatches
                            WHERE Status = '{nameof(RideMatchStatus.Searching)}'
                              AND Deadline > SYSUTCDATETIME()
                              AND UpdatedAt < DATEADD(SECOND, -5, SYSUTCDATETIME())
                            """)).ToList();
            }
            // re-send all stuck searching rides to offer channel again
            foreach (var rideId in stuck)
            {
                _offerSignal.Request(rideId);
            }
        }
    }
}

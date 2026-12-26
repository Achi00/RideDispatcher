using Dapper;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace Dispatch.Worker.Workers
{
    public sealed class ReconcilerWorker : BackgroundService
    {
        private readonly IDbConnectionFactory _connectionFactory;
        private readonly IDriverReservations _driverReservations;
        private readonly ILogger<ReconcilerWorker> _logger;

        public ReconcilerWorker(IDbConnectionFactory connectionFactory, IDriverReservations driverReservations, ILogger<ReconcilerWorker> logger)
        {
            _connectionFactory = connectionFactory;
            _driverReservations = driverReservations;
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // for startup only
            await ReconcileAsync(stoppingToken);
            // every 30 sec
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(30));
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await ReconcileAsync(stoppingToken);
            }
        }

        // checks if slq and redis data are matching, to avoid out of sync state on driver status
        private async Task ReconcileAsync(CancellationToken ct)
        {
            try
            {
                while (true)
                {
                    // restore, sql -> redis
                    await RestoreMissingAsync(ct);
                    // remove redis -> check against sql
                    await RemoveStaleAsync(ct);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex, "Busy-flag reconciliation failed, will retry next tick");
            }
        }

        private async Task RemoveStaleAsync(CancellationToken ct)
        {
            const int BatchSize = 500;
            var batch = new List<string>(BatchSize);

            await foreach (var driverId in _driverReservations.ScanBusyDriverIdsAsync())
            {
                batch.Add(driverId);
                if (batch.Count == BatchSize)
                {
                    await RemoveStaleInBatchAsync(batch);
                    batch.Clear();
                }
            }

            if (batch.Count > 0)
            {
                // last partly filled batch
                await RemoveStaleInBatchAsync(batch);
            }
        }

        // redis check against sql, if redis has leftover flags, we remove it based on slq values
        private async Task RemoveStaleInBatchAsync(List<string> driverIds)
        {
            // at most this hashs set will be same size as BatchSize ~ 500
            HashSet<string> stillMatched;
            await using (var conn = _connectionFactory.CreateConnection())
            {
                stillMatched = (await conn.QueryAsync<string>($"""
                    SELECT CurrentDriverId FROM dbo.RideMatches
                    WHERE Status = '{nameof(RideMatchStatus.Matched)}' AND CurrentDriverId IN @Ids
                    """, new { Ids = driverIds })).ToHashSet();
            }

            // remove stale drivers from redis based on sql reads
            foreach (var driverId in driverIds.Where(id => !stillMatched.Contains(id)))
            {
                await _driverReservations.ForceClearBusyAsync(driverId);
                _logger.LogWarning("Removed stale busy flag for {DriverId}", driverId);
            }
        }

        // checks in slq all matched flags, mark busy in redis to sync, if already matched not issue, is idempotent
        private async Task RestoreMissingAsync(CancellationToken ct)
        {
            const int PageSize = 1000;
            var lastRideId = Guid.Empty;

            while (true)
            {
                // get data from slq, only 1000 at the time, list is fine
                List<(string DriverId, Guid RideId)> page;
                await using (var conn = _connectionFactory.CreateConnection())
                {
                    page = (await conn.QueryAsync<(string DriverId, Guid RideId)>($"""
                        SELECT TOP (@PageSize) CurrentDriverId AS DriverId, RideId
                        FROM dbo.RideMatches
                        WHERE Status = '{nameof(RideMatchStatus.Matched)}' AND RideId > @LastRideId
                        ORDER BY RideId
                        """, new { PageSize, LastRideId = lastRideId })).ToList();
                }

                // add in redis if missing, idempotent, checks in local dictionart which takes data from sql
                foreach (var (driverId, rideId) in page)
                {
                    await _driverReservations.MarkBusyAsync(driverId, rideId);
                }

                if (page.Count < PageSize)
                {
                    break;
                }
                // update to carry on after last frow
                lastRideId = page[^1].RideId;
            }
        }
    }
}

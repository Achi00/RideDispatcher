using Confluent.Kafka;
using StackExchange.Redis;

namespace Dispatch.Worker.Reservations
{
    // controls reservation of driver in redis based on TTL in seconds
    public sealed class DriverReservations : IDriverReservations
    {
        private readonly IDatabase _db;
        private readonly ILogger<DriverReservations> _logger;

        public DriverReservations(IConnectionMultiplexer redis, ILogger<DriverReservations> logger)
        {
            _db = redis.GetDatabase();
            _logger = logger;
        }

        // keys
        private static string OfferKey(string driverId) => $"driver:{driverId}:offer";
        private static string BusyKey(string driverId) => $"driver:{driverId}:busy";

        // set key
        private const string BusySetKey = "drivers:busy";

        // reserver ride based on offer ride state, only if driver is not busy, chack atomicly
        public async Task<bool> TryReserveAsync(string driverId, Guid rideId, TimeSpan ttl)
        {
            var result = await _db.ScriptEvaluateAsync(ReserveIfNotBusyScript,
                keys: [BusyKey(driverId), OfferKey(driverId)],
                values: [rideId.ToString(), (long)ttl.TotalMilliseconds]);
            return (int)result == 1;
        }

        // deletes driver reservation key, passes :offer
        public Task ReleaseAsync(string driverId, Guid rideId) => DeleteIfEqualAsync(OfferKey(driverId), rideId);
        // deletes driver busy key, passes :busy
        public async Task ClearBusyAsync(string driverId, Guid rideId)
        {
            await DeleteIfEqualAsync(BusyKey(driverId), rideId);
            if (!await _db.KeyExistsAsync(BusyKey(driverId)))
            {
                await _db.SetRemoveAsync(BusySetKey, driverId);
            }
        }

        // get id's of all busy drivers
        public async Task<string[]> GetBusyDriverIdsAsync() => (await _db.SetMembersAsync(BusySetKey)).Select(v => v.ToString()).ToArray();

        // check if driver is busy
        public async Task<bool> IsBusyAsync(string driverId)
        {
            return await _db.KeyExistsAsync(BusyKey(driverId));
        }

        // mark driver as busy
        public async Task MarkBusyAsync(string driverId, Guid rideId)
        {
            await _db.StringSetAsync(BusyKey(driverId), rideId.ToString());
            await _db.SetAddAsync(BusySetKey, driverId);
        }

        // helper, acts base on key subfix
        private async Task DeleteIfEqualAsync(string key, Guid rideId)
        {
            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.StringEqual(key, rideId.ToString()));
            _ = transaction.KeyDeleteAsync(key);
            await transaction.ExecuteAsync();
        }

        public async Task ForceClearBusyAsync(string driverId)
        {
            // deleted whole driver:driverId:busy key
            var deleted = await _db.KeyDeleteAsync(BusyKey(driverId));
            // removed one member from drivers:busy set
            var removed = await _db.SetRemoveAsync(BusySetKey, driverId);

            _logger.LogWarning("Cleared stale busy flag for {DriverId} (key deleted: {Deleted}, set member removed: {Removed})",
                driverId, deleted, removed);
        }

        // SSCAN, reads busy keyset in chunks, yield driver ids to be stored in local list and used to remove stale drivers from redis
        public async IAsyncEnumerable<string> ScanBusyDriverIdsAsync()
        {
            await foreach (var member in _db.SetScanAsync(BusySetKey))
            {
                yield return member.ToString();
            }
        }

        // lua scrips to make 2 different check atomic in redis
        private const string ReserveIfNotBusyScript = """
            -- 
            if redis.call('EXISTS', KEYS[1]) == 1 then
                return 0
            end
            -- reseved
            if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', ARGV[2]) then
                return 1
            end
            return 0  
            """;
    }
}

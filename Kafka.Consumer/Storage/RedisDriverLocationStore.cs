using RideHailing.Contracts.Redis;
using RideHailing.Contracts.Setup.Driver;
using StackExchange.Redis;
using System.Text;

namespace LocationService.Storege
{
    public sealed class RedisDriverLocationStore : IDriverLocationStore
    {
        private readonly IConnectionMultiplexer _redis;
        private readonly IDatabase _db;
        // idempotency check
        private readonly Dictionary<string, DriverLocation> _latest = new();
        // check stale drivers, who has not returned signal for N amount of time
        private static readonly TimeSpan LastSeenWriteInterval = TimeSpan.FromSeconds(5);
        private readonly Dictionary<string, DateTimeOffset> _lastSeenWritten = new();

        public RedisDriverLocationStore(IConnectionMultiplexer redis)
        {
            _redis = redis;
            _db = _redis.GetDatabase();
        }
        public async Task<ApplyResult> TryApplyAsync(DriverLocation incoming)
        {
            await TouchLastSeenAsync(incoming);

            if (!_latest.TryGetValue(incoming.DriverId, out var current) || incoming.Timestamp > current.Timestamp)
            {
                _latest[incoming.DriverId] = incoming;

                // using redis geo, updates existing location of driver if exists
                await _db.GeoAddAsync(DriverIndexKeys.Available, new GeoEntry(incoming.Lng, incoming.Lat, incoming.DriverId));
                return ApplyResult.Applied;
            }

            if (current.EventId == incoming.EventId)
            {
                return ApplyResult.Duplicate;
            }

            return ApplyResult.Stale;
        }

        private async Task TouchLastSeenAsync(DriverLocation incoming)
        {
            // use messages own timestamp to rule out old messages from outbox and aviod wrong delay
            var seenAt = incoming.Timestamp;
            if (_lastSeenWritten.TryGetValue(incoming.DriverId, out var last) && seenAt - last < LastSeenWriteInterval)
            {
                // written recently enough
                return;
            }

            // stores in drivers:lastseen as sorted
            await _db.SortedSetAddAsync(
                DriverIndexKeys.LastSeen, 
                incoming.DriverId, 
                seenAt.ToUnixTimeSeconds(),
                // only move the score forward
                SortedSetWhen.GreaterThan);
            // update lastseen
            _lastSeenWritten[incoming.DriverId] = seenAt;
        }
    }
}

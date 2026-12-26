using RideHailing.Contracts.Setup.Driver;

namespace LocationService.Storege
{
    public sealed class InMemoryDriverLocationStore : IDriverLocationStore
    {
        // singleton memory store
        private Dictionary<string, DriverLocation> _latest = new();

        public Task<ApplyResult> TryApplyAsync(DriverLocation incoming)
        {
            if (!_latest.TryGetValue(incoming.DriverId, out var current) || incoming.Timestamp > current.Timestamp)
            {
                _latest[incoming.DriverId] = incoming;
                return Task.FromResult(ApplyResult.Applied);
            }
            
            if (current.EventId == incoming.EventId)
            {
                return Task.FromResult(ApplyResult.Duplicate);
            }

            return Task.FromResult(ApplyResult.Stale);

        }
    }
}

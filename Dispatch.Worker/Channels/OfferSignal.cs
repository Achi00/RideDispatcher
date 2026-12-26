using System.Threading.Channels;

namespace Dispatch.Worker.Channels
{
    // creates unbounded channel, used to deliver signal from TripCreatedHandler to OfferDispatcher -> MatchProgressWorker
    public sealed class OfferSignal : IOfferSignal
    {
        private readonly Channel<Guid> _channel = Channel.CreateUnbounded<Guid>();

        public void Request(Guid rideId) => _channel.Writer.TryWrite(rideId);
        public IAsyncEnumerable<Guid> ReadAllAsync(CancellationToken ct) => _channel.Reader.ReadAllAsync(ct);
    }
}

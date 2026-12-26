namespace Dispatch.Worker.Channels
{
    public interface IOfferSignal
    {
        IAsyncEnumerable<Guid> ReadAllAsync(CancellationToken ct);
        void Request(Guid rideId);
    }
}
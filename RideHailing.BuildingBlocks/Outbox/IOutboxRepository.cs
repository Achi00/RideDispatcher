namespace RideHailing.BuildingBlocks.Outbox
{
    public interface IOutboxRepository
    {
        Task AddAsync(OutboxMessage message);
    }
}
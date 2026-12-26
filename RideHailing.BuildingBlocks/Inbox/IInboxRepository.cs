namespace RideHailing.BuildingBlocks.Inbox
{
    public interface IInboxRepository
    {
        Task<bool> TryAddAsync(InboxMessage message);
    }
}
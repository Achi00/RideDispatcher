using Dapper;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace RideHailing.BuildingBlocks.Outbox
{
    public sealed class OutboxRepository : IOutboxRepository
    {
        private readonly IUnitOfWork _unitOfWork;

        public OutboxRepository(IUnitOfWork unitOfWork)
        {
            _unitOfWork = unitOfWork;
        }

        public Task AddAsync(OutboxMessage message)
        {
            const string sql = """
                INSERT INTO dbo.OutboxMessages (MessageId, Topic, MessageKey, Type, Payload)
                VALUES (@MessageId, @Topic, @MessageKey, @Type, @Payload)
             """;

            return _unitOfWork.Connection.ExecuteAsync(sql, message, _unitOfWork.Transaction);
        }
    }
}

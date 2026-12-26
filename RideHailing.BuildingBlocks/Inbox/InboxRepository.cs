using Dapper;
using Microsoft.Data.SqlClient;
using RideHailing.BuildingBlocks.Data.Interfaces;

namespace RideHailing.BuildingBlocks.Inbox
{
    public sealed class InboxRepository : IInboxRepository
    {
        private readonly IUnitOfWork _unitOfWork;

        public InboxRepository(IUnitOfWork unitOfWork)
        {
            _unitOfWork = unitOfWork;
        }

        /// <summary>
        /// Records that this consumer handled the message, inside the current transaction.
        /// Returns false if it was already handled (duplicate).
        /// </summary>

        public async Task<bool> TryAddAsync(InboxMessage message)
        {
            try
            {
                await _unitOfWork.Connection.ExecuteAsync(
                    "INSERT INTO dbo.InboxMessages (MessageId, Consumer) VALUES (@MessageId, @Consumer)",
                    message,
                    _unitOfWork.Transaction
                );

                return true;
            }
            // 2627 primary key or unique key violation, 2601 unique index violation
            catch (SqlException ex) when (ex.Number is 2627 or 2601)
            {
                return false;
            }
        }
    }
}

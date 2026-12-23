using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;

namespace Dispatch.Worker.Tests
{
    public class MatchFailerTests
    {
        private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IDriverReservations> _reservations = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();

        private readonly Guid _rideId = Guid.NewGuid();

        private MatchFailer CreateSut() => new(
            _unitOfWork.Object, _matches.Object, _outbox.Object,
            _reservations.Object, _attempts.Object, _time);

        private void ArrangeEnded(EndedMatch? ended) =>
            _matches.Setup(m => m.TryFailExpiredAsync(_rideId)).ReturnsAsync(ended);

        [Fact]
        public async Task Does_nothing_when_match_was_already_ended()
        {
            ArrangeEnded(null);

            await CreateSut().FailAsync(_rideId, "Deadline passed", CancellationToken.None);

            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _reservations.Verify(r => r.ReleaseAsync(It.IsAny<string>(), It.IsAny<Guid>()), Times.Never);
        }
    }
}

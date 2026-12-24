using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;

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

            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DispatchEvents &&
                m.MessageKey == _rideId.ToString() &&
                m.Type == nameof(MatchFailed))), Times.Never);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _reservations.Verify(r => r.ReleaseAsync(It.IsAny<string>(), It.IsAny<Guid>()), Times.Never);
        }

        [Fact]
        public async Task Publishes_MatchFailed_without_release_when_no_offer_was_open()
        {
            var ended = new EndedMatch(_rideId, null, RideMatchStatus.Searching);

            ArrangeEnded(ended);

            await CreateSut().FailAsync(_rideId, It.IsAny<string>(), CancellationToken.None);

            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DispatchEvents &&
                m.MessageKey == _rideId.ToString() &&
                m.Type == nameof(MatchFailed))), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Once);
            _attempts.Verify(a => a.SetOutcomeAsync(_rideId, It.IsAny<string>(), It.IsAny<OfferOutcome>()), Times.Never);
            _reservations.Verify(r => r.ReleaseAsync(It.IsAny<string>(), _rideId), Times.Never);
        }

        [Fact]
        public async Task Cancels_attempt_and_releases_driver_when_offer_was_open()
        {
            var ended = new EndedMatch(_rideId, "driver-1", RideMatchStatus.Offered);

            ArrangeEnded(ended);

            await CreateSut().FailAsync(_rideId, It.IsAny<string>(), CancellationToken.None);

            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DispatchEvents &&
                m.MessageKey == _rideId.ToString() &&
                m.Type == nameof(MatchFailed))), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Once);
            _attempts.Verify(a => a.SetOutcomeAsync(_rideId, "driver-1", OfferOutcome.Cancelled), Times.Once);
            _reservations.Verify(r => r.ReleaseAsync(It.IsAny<string>(), _rideId), Times.Once);
        }

        [Fact]
        public async Task Releases_driver_only_after_commit()
        {
            var ended = new EndedMatch(_rideId, "driver-1", RideMatchStatus.Offered);

            ArrangeEnded(ended);

            var calls = new List<string>();
            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => calls.Add("release")).Returns(Task.CompletedTask);

            await CreateSut().FailAsync(_rideId, It.IsAny<string>(), CancellationToken.None);

            Assert.Equal(["commit", "release"], calls);
        }
    }
}

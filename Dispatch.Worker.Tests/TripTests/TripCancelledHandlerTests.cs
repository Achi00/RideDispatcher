using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.Trips.Handlers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Trips;

namespace Dispatch.Worker.Tests.TripTests
{
    public class TripCancelledHandlerTests
    {
        private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IInboxRepository> _inbox = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IDriverReservations> _reservations = new();

        private readonly Guid _messageId = Guid.NewGuid();
        private readonly Guid _rideId = Guid.NewGuid();
        private readonly List<string> _calls = [];

        public TripCancelledHandlerTests()
        {
            _inbox.Setup(i => i.TryAddAsync(It.IsAny<InboxMessage>())).ReturnsAsync(true);

            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => _calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => _calls.Add("release")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ClearBusyAsync("driver-1", _rideId))
                .Callback(() => _calls.Add("clear-busy")).Returns(Task.CompletedTask);
        }

        private TripCancelledHandler CreateSut() => new(
        _unitOfWork.Object, _inbox.Object, _matches.Object, NullLogger<TripCancelledHandler>.Instance, _attempts.Object, _outbox.Object, _reservations.Object, _time);

        private void ArrangeCancelled(EndedMatch? ended) =>
            _matches.Setup(m => m.TryCancelAsync(_rideId, 2)).ReturnsAsync(ended);

        private Task HandleAsync() => CreateSut().HandleAsync(
            _messageId,
            new TripCancelled(Guid.NewGuid(), _rideId, 2, _time.GetUtcNow()),
            CancellationToken.None);

        private void VerifyDriverEvent(string type)
        {
            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DriverOffers &&
                m.MessageKey == "driver-1" &&
                m.Type == type &&
                m.Payload.Contains(_rideId.ToString()))), Times.Once);

            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Once);
        }

        private void VerifyNoDriverEvent() =>
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);

        private void VerifyAttemptUntouched() =>
            _attempts.Verify(a => a.SetOutcomeAsync(
                It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<OfferOutcome>()), Times.Never);

        [Fact]
        public async Task Skips_duplicate_message()
        {
            _inbox.Setup(i => i.TryAddAsync(It.IsAny<InboxMessage>())).ReturnsAsync(false);

            await HandleAsync();

            _matches.Verify(m => m.TryCancelAsync(It.IsAny<Guid>(), It.IsAny<int>()), Times.Never);
            VerifyNoDriverEvent();
            Assert.Empty(_calls);
        }

        [Fact]
        public async Task Commits_inbox_row_when_match_is_not_cancellable()
        {
            ArrangeCancelled(null);

            await HandleAsync();

            VerifyNoDriverEvent();
            VerifyAttemptUntouched();
            Assert.Equal(["commit"], _calls);
        }

        [Fact]
        public async Task Only_commits_when_no_driver_was_involved()
        {
            ArrangeCancelled(new EndedMatch(_rideId, null, RideMatchStatus.Searching));

            await HandleAsync();

            VerifyNoDriverEvent();
            VerifyAttemptUntouched();
            Assert.Equal(["commit"], _calls);
        }

        [Fact]
        public async Task Withdraws_open_offer_and_releases_reservation_after_commit()
        {
            ArrangeCancelled(new EndedMatch(_rideId, "driver-1", RideMatchStatus.Offered));

            await HandleAsync();

            _attempts.Verify(a => a.SetOutcomeAsync(_rideId, "driver-1", OfferOutcome.Cancelled), Times.Once);
            VerifyDriverEvent(nameof(OfferWithdrawn));
            Assert.Equal(["commit", "release"], _calls);
        }

        [Fact]
        public async Task Unassigns_matched_driver_and_clears_busy_after_commit()
        {
            ArrangeCancelled(new EndedMatch(_rideId, "driver-1", RideMatchStatus.Matched));

            await HandleAsync();

            VerifyAttemptUntouched();
            VerifyDriverEvent(nameof(DriverUnassigned));
            Assert.Equal(["commit", "clear-busy"], _calls);
        }
    }
}

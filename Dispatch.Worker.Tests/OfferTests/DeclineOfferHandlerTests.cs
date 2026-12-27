using Dispatch.Worker.Channels;
using Dispatch.Worker.Offers.Commands;
using Dispatch.Worker.Offers.Enums;
using Dispatch.Worker.Offers.Handlers;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Options;

namespace Dispatch.Worker.Tests.OfferTests
{
    public class DeclineOfferHandlerTests
    {
        private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IDriverReservations> _reservations = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();
        private readonly Mock<IOfferSignal> _offerSignal = new();

        private readonly DispatchOptions _options = new();
        private readonly Guid _rideId = Guid.NewGuid();
        private readonly DeclineOffer _command = new("driver-1");

        private DeclineOfferHandler CreateSut()
        {
            var options = new Mock<IOptionsMonitor<DispatchOptions>>();
            options.SetupGet(o => o.CurrentValue).Returns(_options);

            return new DeclineOfferHandler(
                _unitOfWork.Object, _matches.Object, _attempts.Object, NullLogger<DeclineOfferHandler>.Instance, _reservations.Object, _offerSignal.Object
            );
        }

        private void ArrangeDeclineUpdate(bool succeeds) =>
            _matches.Setup(m => m.TryMarkSearchingAgainAsync(_rideId, "driver-1")).ReturnsAsync(succeeds);

        private void VerifyNothingChanged()
        {
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
            _reservations.Verify(r => r.ReleaseAsync(It.IsAny<string>(), It.IsAny<Guid>()), Times.Never);
            _offerSignal.Verify(s => s.Request(It.IsAny<Guid>()), Times.Never);
        }

        [Fact]
        public async Task Declines_offer_and_returns_done()
        {
            ArrangeDeclineUpdate(succeeds: true);

            // store sequence of calls
            var calls = new List<string>();

            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => calls.Add("release")).Returns(Task.CompletedTask);
            _offerSignal.Setup(o => o.Request(_rideId))
                .Callback(() => calls.Add("signal"));

            var result = await CreateSut().HandleAsync(_rideId, _command, It.IsAny<CancellationToken>());

            Assert.Equal(OfferResponseResult.Done, result);

            Assert.Equal(["commit", "release", "signal"], calls);
        }

        [Fact]
        public async Task Releases_then_signals_only_after_commit()
        {
            ArrangeDeclineUpdate(succeeds: true);

            var calls = new List<string>();
            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => calls.Add("release")).Returns(Task.CompletedTask);
            _offerSignal.Setup(s => s.Request(_rideId))
                .Callback(() => calls.Add("signal"));

            await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(["commit", "release", "signal"], calls);
        }

        [Fact]
        public async Task Returns_no_longer_available_when_offer_is_gone()
        {
            ArrangeDeclineUpdate(succeeds: false);

            _matches.Setup(m => m.GetAsync(_rideId))
                .ReturnsAsync(new RideMatch { RideId = _rideId, RiderId = "rider-1" });

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(OfferResponseResult.NoLongerAvailable, result);
            VerifyNothingChanged();
        }

        [Fact]
        public async Task Returns_not_found_when_ride_does_not_exist()
        {
            ArrangeDeclineUpdate(succeeds: false);
            _matches.Setup(m => m.GetAsync(_rideId)).ReturnsAsync((RideMatch?)null);

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(OfferResponseResult.NotFound, result);
            VerifyNothingChanged();
        }
    }
}

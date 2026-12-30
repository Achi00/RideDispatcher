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
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Setup.Kafka;

namespace Dispatch.Worker.Tests.OfferTests
{
    public class AcceptOfferHandlerTests
    {
        private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IDriverReservations> _reservations = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();

        private readonly DispatchOptions _options = new();
        private readonly Guid _rideId = Guid.NewGuid();
        private readonly AcceptOffer _command = new("driver-1");

        private AcceptOfferHandler CreateSut()
        {
            var options = new Mock<IOptionsMonitor<DispatchOptions>>();
            options.SetupGet(o => o.CurrentValue).Returns(_options);

            return new AcceptOfferHandler(
                _unitOfWork.Object, _matches.Object, _outbox.Object, _attempts.Object, NullLogger<AcceptOfferHandler>.Instance, _time, _reservations.Object
            );
        }

        private void ArrangeMatchUpdate(bool succeeds) =>
            _matches.Setup(m => m.TryMatchDriverAsync(_rideId, "driver-1")).ReturnsAsync(succeeds);

        [Fact]
        public async Task Accepts_offer_returns_done()
        {
            ArrangeMatchUpdate(succeeds: true);

            // store sequence of calls
            var calls = new List<string>();

            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.MarkBusyAsync("driver-1", _rideId))
                .Callback(() => calls.Add("busy")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => calls.Add("release")).Returns(Task.CompletedTask);

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DispatchEvents &&
                m.MessageKey == _rideId.ToString() &&
                m.Type == nameof(DriverAssigned))), Times.Once);


            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Once);
            
            Assert.Equal(OfferResponseResult.Done, result);

            Assert.Equal(["commit", "busy", "release"], calls);
        }

        [Fact]
        public async Task Returns_done_even_when_redis_fails_after_commit()
        {
            ArrangeMatchUpdate(succeeds: true);

            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()));

            _reservations.Setup(r => r.MarkBusyAsync("driver-1", _rideId)).ThrowsAsync(new TimeoutException());

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(OfferResponseResult.Done, result);
            _reservations.Verify(r => r.MarkBusyAsync("driver-1", _rideId), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task Returns_no_longer_available_when_offer_is_gone()
        {
            ArrangeMatchUpdate(succeeds: false);

            _matches.Setup(m => m.GetAsync(_rideId)).ReturnsAsync(new RideMatch { RideId = _rideId, RiderId = "rider-1" });

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(OfferResponseResult.NoLongerAvailable, result);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
        }
        [Fact]
        public async Task Returns_not_found_when_offer_is_gone()
        {
            ArrangeMatchUpdate(succeeds: false);

            _matches.Setup(m => m.GetAsync(_rideId)).ReturnsAsync((RideMatch?)null);

            var result = await CreateSut().HandleAsync(_rideId, _command, CancellationToken.None);

            Assert.Equal(OfferResponseResult.NotFound, result);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
        }
    }
}

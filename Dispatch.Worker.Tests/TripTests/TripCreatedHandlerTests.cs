using Dispatch.Worker.Channels;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.Trips.Handlers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Locations;
using RideHailing.Contracts.Trips;

namespace Dispatch.Worker.Tests.TripTests
{
    public class TripCreatedHandlerTests
    {
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IInboxRepository> _inbox = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOfferSignal> _offerSignal = new();
        private readonly DispatchOptions _options = new();

        private readonly Guid _messageId = Guid.NewGuid();
        private readonly Guid _rideId = Guid.NewGuid();
        private readonly DateTimeOffset _createdAt = new(2026, 12, 19, 12, 0, 0, TimeSpan.Zero);

        private TripCreatedHandler CreateSut()
        {
            var options = new Mock<IOptionsMonitor<DispatchOptions>>();
            options.SetupGet(o => o.CurrentValue).Returns(_options);

            var locator = new Mock<DriverLocator.DriverLocatorClient>();

            return new TripCreatedHandler(
                locator.Object,
                _unitOfWork.Object,
                _inbox.Object,
                _matches.Object,
                NullLogger<TripCreatedHandler>.Instance,
                _offerSignal.Object,
                options.Object);
        }

        private void ArrangeInbox(bool isNew) =>
            _inbox.Setup(i => i.TryAddAsync(It.IsAny<InboxMessage>())).ReturnsAsync(isNew);

        private Task HandleAsync() => CreateSut().HandleAsync(
            _messageId,
            new TripCreated(Guid.NewGuid(), _rideId, "rider-1", 41.7, 44.8, 41.4, 44.9, 1, _createdAt),
            CancellationToken.None);

        [Fact]
        public async Task Creates_searching_match_with_deadline_based_on_trip_creation()
        {
            ArrangeInbox(isNew: true);
            var expectedDeadline = _createdAt.UtcDateTime + _options.MatchTimeout;

            await HandleAsync();

            _matches.Verify(m => m.AddAsync(It.Is<RideMatch>(x =>
                x.RideId == _rideId &&
                x.RiderId == "rider-1" &&
                x.Status == RideMatchStatus.Searching &&
                x.Deadline == expectedDeadline &&
                x.TripVersion == 1)), Times.Once);
        }

        [Fact]
        public async Task Signals_only_after_commit()
        {
            ArrangeInbox(isNew: true);

            var calls = new List<string>();
            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _offerSignal.Setup(s => s.Request(_rideId))
                .Callback(() => calls.Add("signal"));

            await HandleAsync();

            Assert.Equal(["commit", "signal"], calls);
        }

        [Fact]
        public async Task Skips_duplicate_message()
        {
            ArrangeInbox(isNew: false);

            await HandleAsync();

            _matches.Verify(m => m.AddAsync(It.IsAny<RideMatch>()), Times.Never);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _offerSignal.Verify(s => s.Request(It.IsAny<Guid>()), Times.Never);
        }
    }
}

using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Locations;
using Dispatch.Worker.RideMatches.Model;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Setup.Kafka;
using StackExchange.Redis;

namespace Dispatch.Worker.Tests.OfferTests
{
    public class OfferMakerTests
    {
        private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();
        private readonly Mock<IDriverLocator> _locator = new();
        private readonly Mock<IDriverReservations> _reservations = new();
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IMatchFailer> _matchFailer = new();
        private readonly DispatchOptions _options = new();
        private readonly Mock<IConnectionMultiplexer> _redis = new();


        private OfferMaker CreateSut()
        {
            var optionsMonitor = new Mock<IOptionsMonitor<DispatchOptions>>();
            optionsMonitor.SetupGet(x => x.CurrentValue).Returns(_options);

            return new OfferMaker(
                _unitOfWork.Object, _matches.Object, _locator.Object,
                _outbox.Object, _matchFailer.Object, _attempts.Object,
                NullLogger<OfferMaker>.Instance, _reservations.Object, _time,
                optionsMonitor.Object);
        }

        [Fact]
        public async Task Skips_busy_nearest_driver_and_reserves_the_next()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4), new("driver-2", 0.9)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(false);
            _reservations.Setup(r => r.TryReserveAsync("driver-2", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-2", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-2", It.IsAny<DateTime>()), Times.Once);
            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>()), Times.Never);
        }

        [Fact]
        public async Task Reserves_nearest_driver_when_free()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4), new("driver-2", 0.9)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _reservations.Verify(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>()), Times.Once);
            _reservations.Verify(r => r.TryReserveAsync("driver-2", It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>()), Times.Once);
        }

        [Fact]
        public async Task Skips_already_tried_driver_without_trying_to_reserve()
        {
            var rideId = ArrangeSearchingRide(
                triedDrivers: ["driver-1"],
                nearby: [new("driver-1", 0.4), new("driver-2", 0.9)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-2", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-2", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _reservations.Verify(r => r.TryReserveAsync("driver-1", It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
            _reservations.Verify(r => r.TryReserveAsync("driver-2", rideId, It.IsAny<TimeSpan>()), Times.Once);
            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-2", It.IsAny<DateTime>()), Times.Once);
        }

        [Fact]
        public async Task No_Nearby_Driver_Found()
        {
            var rideId = ArrangeSearchingRide();

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Once);

            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
            _matches.Verify(m => m.TryMarkOfferedAsync(It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<DateTime>()), Times.Never);
            _matchFailer.Verify(f => f.FailAsync(It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task Stays_searching_when_no_driver_is_nearby()
        {
            // nearby is empty
            var rideId = ArrangeSearchingRide();

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Once);
            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
            _matches.Verify(m => m.TryMarkOfferedAsync(It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<DateTime>()), Times.Never);
            _matchFailer.Verify(f => f.FailAsync(It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        // deadline
        [Fact]
        public async Task Searcher_when_deadline_not_passed()
        {
            // deadline 2 minute as default
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _matchFailer.Verify(f => f.FailAsync(rideId, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.AtLeastOnce);
            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.AtLeastOnce);
        }

        [Fact]
        public async Task Fails_match_when_deadline_has_passed()
        {
            // deadline 2 minute as default
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            // 1 min passed deadline  
            _time.Advance(TimeSpan.FromMinutes(3));

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _matchFailer.Verify(f => f.FailAsync(rideId, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Never);
            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
        }

        [Fact]
        public async Task Fails_match_when_deadline_is_exactly_now()
        {
            // deadline 2 minute as default
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            // at deatline 
            _time.Advance(TimeSpan.FromMinutes(2));

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _matchFailer.Verify(f => f.FailAsync(rideId, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Never);
            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
        }

        [Theory]
        [InlineData(RideMatchStatus.Offered)]
        [InlineData(RideMatchStatus.Matched)]
        [InlineData(RideMatchStatus.Cancelled)]
        [InlineData(RideMatchStatus.Failed)]
        public async Task Does_nothing_when_match_not_found(RideMatchStatus status)
        {
            var rideId = Guid.NewGuid();

            var match = SearchingMatch(rideId, deadline: _time.GetUtcNow().UtcDateTime.AddMinutes(2), status);

            _matches.Setup(m => m.GetAsync(rideId)).ReturnsAsync(match);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);


            _locator.Verify(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Never);

            _reservations.Verify(r => r.TryReserveAsync(It.IsAny<string>(), It.IsAny<Guid>(), It.IsAny<TimeSpan>()), Times.Never);
            _matchFailer.Verify(f => f.FailAsync(It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task Releases_reservation_when_match_changed_while_offering()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(false);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);


            _reservations.Verify(r => r.ReleaseAsync("driver-1", rideId), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
        }

        // conditional update of status, searching -> offered
        [Fact]
        public async Task Releases_reservation_when_match_is_no_longer_searching()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(false);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);


            _reservations.Verify(r => r.ReleaseAsync("driver-1", rideId), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
            _outbox.Verify(o => o.AddAsync(It.IsAny<OutboxMessage>()), Times.Never);
        }

        [Fact]
        public async Task Releases_reservation_and_rethrows_when_offer_transaction_fails()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(true);
            _outbox.Setup(o => o.AddAsync(It.IsAny<OutboxMessage>())).ThrowsAsync(new InvalidOperationException("db down"));

            await Assert.ThrowsAsync<InvalidOperationException>(
                () => CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None));

            _reservations.Verify(r => r.ReleaseAsync("driver-1", rideId), Times.Once);
            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task Writes_attempt_and_DriverOffered_event_and_commits_on_success()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _attempts.Verify(a => a.AddAsync(It.Is<OfferAttempt>(x =>x.RideId == rideId && x.DriverId == "driver-1")), Times.Once);
            _outbox.Verify(o => o.AddAsync(It.Is<OutboxMessage>(m =>
                m.Topic == Topics.DriverOffers &&
                m.MessageKey == "driver-1" &&
                m.Type == nameof(DriverOffered))), Times.Once);

            _unitOfWork.Verify(u => u.CommitAsync(It.IsAny<CancellationToken>()), Times.Once);
            _reservations.Verify(r => r.ReleaseAsync("driver-1", rideId), Times.Never);
        }

        [Fact]
        public async Task Offer_expires_after_timeout_and_reservation_outlives_it()
        {
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);
            var expectedTtl = _options.OfferTimeout + _options.ReservationMargin;
            var expectedExpiry = _time.GetUtcNow().UtcDateTime + _options.OfferTimeout;

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _reservations.Verify(r => r.TryReserveAsync("driver-1", rideId, expectedTtl), Times.Once);
            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-1", expectedExpiry), Times.Once);
        }
        [Fact]
        public async Task Offer_expiry_limited_if_not_enought_time_left_till_deadline()
        {
            var deadline = _time.GetUtcNow().UtcDateTime.AddMinutes(2);
            // 2 minute deadline
            var rideId = ArrangeSearchingRide(nearby: [new("driver-1", 0.4)]);

            // advanced by 1m50s, 10 sec till deadline
            _time.Advance(TimeSpan.FromSeconds(110));

            _reservations.Setup(r => r.TryReserveAsync("driver-1", rideId, It.IsAny<TimeSpan>())).ReturnsAsync(true);
            _matches.Setup(m => m.TryMarkOfferedAsync(rideId, "driver-1", It.IsAny<DateTime>())).ReturnsAsync(true);

            await CreateSut().MakeNextOfferAsync(rideId, CancellationToken.None);

            _matches.Verify(m => m.TryMarkOfferedAsync(rideId, "driver-1", deadline), Times.Once);
        }

        private Guid ArrangeSearchingRide(IEnumerable<string>? triedDrivers = null, params DriverCandidate[] nearby)
        {
            var rideId = Guid.NewGuid();

            _matches.Setup(m => m.GetAsync(rideId))
                .ReturnsAsync(SearchingMatch(rideId, deadline: _time.GetUtcNow().UtcDateTime.AddMinutes(2)));
            _attempts.Setup(a => a.GetTriedDriverIdsAsync(rideId))
                .ReturnsAsync(new HashSet<string>(triedDrivers ?? []));
            _locator.Setup(l => l.FindNearbyAsync(It.IsAny<double>(), It.IsAny<double>(),
                    It.IsAny<double>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(nearby);

            return rideId;
        }

        private static RideMatch SearchingMatch(Guid rideId, DateTime deadline) => new()
        {
            RideId = rideId,
            RiderId = "rider-1",
            PickupLat = 41.7,
            PickupLng = 44.8,
            Status = RideMatchStatus.Searching,
            Deadline = deadline,
            TripVersion = 1
        };

        // sets status
        private static RideMatch SearchingMatch(Guid rideId, DateTime deadline, RideMatchStatus status) => new()
        {
            RideId = rideId,
            RiderId = "rider-1",
            PickupLat = 41.7,
            PickupLng = 44.8,
            Status = status,
            Deadline = deadline,
            TripVersion = 1
        };
    }
}

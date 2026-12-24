using Dispatch.Worker.Offers.Commands;
using Dispatch.Worker.Offers.Handlers;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Options;

namespace Dispatch.Worker.Tests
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
                _unitOfWork.Object, _matches.Object, _outbox.Object, _attempts.Object, NullLogger<AcceptOfferHandler>.Instance, _time
            );
        }

        private void ArrangeMatchUpdate(bool succeeds) =>
            _matches.Setup(m => m.TryMatchDriverAsync(_rideId, "driver-1")).ReturnsAsync(succeeds);

        [Fact]
        public async Task Accepts_offer_returns_done()
        {

        }
    }
}

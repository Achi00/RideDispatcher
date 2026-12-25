using Dispatch.Worker.Channels;
using Dispatch.Worker.Offers.Commands;
using Dispatch.Worker.Offers.Handlers;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Repositories;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Dispatch.Options;

namespace Dispatch.Worker.Tests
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
    }
}

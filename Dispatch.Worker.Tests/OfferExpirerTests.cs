using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Enums;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox;

namespace Dispatch.Worker.Tests
{
    public class OfferExpirerTests
    {
        private readonly Mock<IUnitOfWork> _unitOfWork = new();
        private readonly Mock<IRideMatchRepository> _matches = new();
        private readonly Mock<IOutboxRepository> _outbox = new();
        private readonly Mock<IOfferAttemptRepository> _attempts = new();
        private readonly Mock<IDriverReservations> _reservations = new();

        private readonly Guid _rideId = Guid.NewGuid();

        private OfferExpirer CreateSut() => new(_outbox.Object, _matches.Object, _unitOfWork.Object, _attempts.Object, _reservations.Object, NullLogger<OfferExpirer>.Instance);

        private void ArrangeExpired(string? driverId) => _matches.Setup(m => m.TryExpireOfferAsync(_rideId)).ReturnsAsync(driverId);

        [Fact]
        public async Task Marks_attempt_timed_out_and_releases_driver_after_commit()
        {
            ArrangeExpired("driver-1");

            var calls = new List<string>();
            _unitOfWork.Setup(u => u.CommitAsync(It.IsAny<CancellationToken>()))
                .Callback(() => calls.Add("commit")).Returns(Task.CompletedTask);
            _reservations.Setup(r => r.ReleaseAsync("driver-1", _rideId))
                .Callback(() => calls.Add("release")).Returns(Task.CompletedTask);

            var expired = await CreateSut().ExpireAsync(_rideId, CancellationToken.None);

            Assert.True(expired);
            _attempts.Verify(a => a.SetOutcomeAsync(_rideId, "driver-1", OfferOutcome.TimedOut), Times.Once);
            Assert.Equal(["commit", "release"], calls);
        }
    }
}

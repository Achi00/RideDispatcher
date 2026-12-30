using DriverSimulator.Routing;
using DriverSimulator.Routing.Models;
using System.Security.Cryptography;

namespace Dispatch.Worker.Tests
{
    public class DriverRouteTests
    {
        // 10 s along lat, then 20 s along lng
        private static readonly RoutePlan Plan = new(
            [new GeoPoint(0, 0), new GeoPoint(10, 0), new GeoPoint(10, 20)],
            [10, 20]);

        [Theory]
        [InlineData(0.5, 1, 0.5, 0, false)] // less than a second still moves
        [InlineData(5, 1, 5, 0, false)] // halfway through the first segment
        [InlineData(15, 1, 10, 5, false)] // crosses into the second in one call
        [InlineData(5, 2, 10, 0, false)] // twice as fast: exactly at the second point
        [InlineData(65, 1, 10, 20, true)] // over a minute: arrived, stays at the end
        public void Advance_moves_driver_along_route(
            double seconds, double speedFactor, double lat, double lng, bool arrived)
        {
            var route = new DriverRoute(Plan, speedFactor);

            var position = route.Advance(TimeSpan.FromSeconds(seconds));

            Assert.Equal(lat, position.Lat, precision: 6);
            Assert.Equal(lng, position.Lng, precision: 6);
            Assert.Equal(arrived, route.IsArrived);
        }
    }
}

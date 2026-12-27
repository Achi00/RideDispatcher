using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing
{
    // routes driver in OSRM provided path
    public sealed class DriverRoute
    {
        private readonly RoutePlan _plan;
        // e.g. 1.2 = 20% faster than OSRM expects, wil used to calculate arrival time
        private readonly double _speedFactor;
        // cursor: between Points[_segment] and Points[_segment + 1]
        private int _segment;
        // progress inside that segment
        private double _secondsInSegment;

        public DriverRoute(RoutePlan plan, double speedFactor)
        {
            _plan = plan;
            _speedFactor = speedFactor;
        }

        public GeoPoint Advance(TimeSpan elapsed)
        {
            // add elapsed seconds * speed factor to _secondsInSegment
            // while not arrived and _secondsInSegment >= this segment's duration: subtract that duration, move the cursor forward
            // if arrived: return the last point
            // otherwise: interpolate between the two points of the current segment
            throw new NotImplementedException();
        }
    }
}

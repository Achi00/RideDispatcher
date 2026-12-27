using DriverSimulator.Routing.Models;

namespace DriverSimulator.Routing
{
    // routes driver in OSRM provided path, decides after x amount of time where driver is, one der driver
    public sealed class DriverRoute
    {
        private readonly RoutePlan _plan;
        // e.g. 1.2 = 20% faster than OSRM expects, wil used to calculate arrival time
        private readonly double _speedFactor;
        // cursor: between Points[_segment] and Points[_segment + 1]
        private int _segment;
        // progress inside that segment
        private double _secondsInSegment;

        // if current cursor valud is same or more than total routePlan segments value, recalculated on every call
        private bool IsArrived => _segment >= _plan.DurationsSec.Count;

        public DriverRoute(RoutePlan plan, double speedFactor)
        {
            _plan = plan;
            _speedFactor = speedFactor;
        }

        // advance driver in route
        public GeoPoint Advance(TimeSpan elapsed)
        {
            _secondsInSegment += elapsed.TotalSeconds * _speedFactor;
            
            // which segment the driver is in
            while (!IsArrived && _secondsInSegment >= _plan.DurationsSec[_segment])
            {
                _secondsInSegment -= _plan.DurationsSec[_segment];
                //move the cursor forward
                _segment++;
            }

            if (IsArrived)
            {
                // return last point
                return _plan.Points[_plan.Points.Count - 1];
            }

            var from = _plan.Points[_segment];
            var to = _plan.Points[_segment + 1];
            var fraction = _secondsInSegment / _plan.DurationsSec[_segment];

            var lat = from.Lat + (to.Lat - from.Lat) * fraction;
            var lng = from.Lng + (to.Lng - from.Lng) * fraction;

            return new GeoPoint(lat, lng);
        }
    }
}

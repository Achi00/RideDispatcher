using System.ComponentModel.DataAnnotations;

namespace RideHailing.Contracts.Dispatch.Options
{
    public sealed class DispatchOptions
    {
        public const string Section = "Dispatch";
        
        [Range(typeof(TimeSpan), "00:00:01", "00:10:00")]
        public TimeSpan OfferTimeout { get; init; } = TimeSpan.FromSeconds(15);
        
        [Range(typeof(TimeSpan), "00:00:00", "00:01:00")]
        public TimeSpan ReservationMargin { get; init; } = TimeSpan.FromSeconds(5);
        
        [Range(typeof(TimeSpan), "00:00:00", "00:01:00")]
        public TimeSpan AcceptGrace { get; init; } = TimeSpan.FromSeconds(2);

        [Range(typeof(TimeSpan), "00:00:01", "01:00:00")]
        public TimeSpan MatchTimeout { get; init; } = TimeSpan.FromMinutes(2);

        [Range(0.1, 100)]
        public double SearchRadiusKm { get; init; } = 3;

        [Range(1, 100)]

        public int CandidateLimit { get; init; } = 10;
    }
}

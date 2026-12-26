using Dispatch.Worker.RideMatches.Enums;

namespace Dispatch.Worker.RideMatches.Model
{
    public sealed record EndedMatch(Guid RideId, string? DriverId, RideMatchStatus PreviousStatus);

}

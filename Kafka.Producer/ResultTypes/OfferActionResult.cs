namespace DriverSimulator.ResultTypes
{
    public abstract record OfferActionResult
    {
        // 204
        public sealed record AcceptedOrDeclined : OfferActionResult;
        // 404
        public sealed record NotFound : OfferActionResult;
        // 409
        public sealed record Conflict(ApiProblemDetails? Problem) : OfferActionResult;
    }
}

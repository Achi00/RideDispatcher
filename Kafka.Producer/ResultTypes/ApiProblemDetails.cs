namespace DriverSimulator.ResultTypes
{
    // Mirrors RFC 7807/9457 ProblemDetails
    public sealed record ApiProblemDetails(
    string? Type = null,
    string? Title = null,
    int? Status = null,
    string? Detail = null,
    string? Instance = null);
}

using DriverSimulator.BgServices;
using DriverSimulator.Http;
using DriverSimulator.Messaging;
using DriverSimulator.Offers.Services;
using DriverSimulator.Routing;
using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;
using RideHailing.BuildingBlocks.Data;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Setup.Kafka;

var builder = Host.CreateApplicationBuilder(args);

var connectionString =
    "Server=localhost;" +
    "Database=RideServiceDb;" +
    "Integrated Security=True;" +
    "TrustServerCertificate=True;";

// producer's singleton services
builder.Services.AddKafka();
// kafka options
builder.Services.AddOptions<KafkaConsumerOptions>()
    .BindConfiguration(KafkaConsumerOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();
// simulated bg worker
builder.Services.AddHostedService<DriverSimulatorWorker>();
// connection factory
builder.Services.AddSingleton<IDbConnectionFactory>(new SqlConnectionFactory(connectionString));
// outbox repository
builder.Services.AddScoped<IOutboxRepository, OutboxRepository>();
builder.Services.AddScoped<IUnitOfWork, UnitOfWork>();

builder.Services.AddSingleton<DeadLetterPublisher>();
builder.Services.AddSingleton<OfferResponder>();

builder.Services.AddSingleton<IRouteProvider, OsrmRouteProvider>();

// time
builder.Services.AddSingleton(TimeProvider.System);
// consumer
builder.Services.AddHostedService<DriverOffersConsumer>();
// dispatch http client
builder.Services.AddSingleton<DispatchClient>();

// http client factory
// dispatch
builder.Services.AddHttpClient("Dispatch", client =>
{
    var dispatchUrl = builder.Configuration["Services:Dispatch"]
        ?? throw new InvalidOperationException("Services:Dispatch URL is not configured.");

    client.BaseAddress = new Uri(dispatchUrl);
    // timeout shorter what offer expiration
    client.Timeout = TimeSpan.FromSeconds(5);
});

builder.Services.AddHttpClient("Route", client =>
{
    var routeUrl = builder.Configuration["Services:Route"]
        ?? throw new InvalidOperationException("Services:Route URL is not configured.");

    client.BaseAddress = new Uri(routeUrl);
    // timeout shorter what offer expiration
    client.Timeout = TimeSpan.FromSeconds(5);
});



var host = builder.Build();

// TESTING: run route at startup
using (var scope = host.Services.CreateAsyncScope())
{
    var provider = scope.ServiceProvider.GetRequiredService<IRouteProvider>();

    var from = new GeoPoint(44.8015, 41.6934);
    var to = new GeoPoint(44.9547, 41.6692);

    var cts = new CancellationTokenSource();

    var result = await provider.GetRouteAsync(from, to, cts.Token);

    if (result is not null)
    {
        Console.WriteLine(result.Points);
        Console.WriteLine(result.DurationsSec);
    }
    else
    {
        Console.WriteLine("no route");
    }
}
            
await host.RunAsync();
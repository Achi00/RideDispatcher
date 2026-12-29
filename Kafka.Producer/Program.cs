using DriverSimulator.BgServices;
using DriverSimulator.Channels;
using DriverSimulator.Http;
using DriverSimulator.Messaging;
using DriverSimulator.Offers.Services;
using DriverSimulator.Options;
using DriverSimulator.Routing;
using DriverSimulator.Routing.Interfaces;
using DriverSimulator.Routing.Models;
using RideHailing.BuildingBlocks.Data;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.Contracts.Setup.Kafka;
using System.Numerics;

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
// simulator options
builder.Services.AddOptions<SimulatorOptions>().BindConfiguration(SimulatorOptions.Section);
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

// channel for driver commands
builder.Services.AddSingleton<IDriverCommands, DriverCommands>();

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
            
await host.RunAsync();  
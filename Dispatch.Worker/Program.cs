using Dispatch.Worker.Channels;
using Dispatch.Worker.Messaging;
using Dispatch.Worker.Offers.Endpoints;
using Dispatch.Worker.Offers.Handlers;
using Dispatch.Worker.Reservations;
using Dispatch.Worker.RideMatches.Infrastructure.Locations;
using Dispatch.Worker.RideMatches.Locations;
using Dispatch.Worker.RideMatches.Repositories;
using Dispatch.Worker.RideMatches.Services;
using Dispatch.Worker.Trips.Handlers;
using Dispatch.Worker.Workers;
using RideHailing.BuildingBlocks.Data;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.BuildingBlocks.Outbox.Options;
using RideHailing.Contracts.Dispatch.Options;
using RideHailing.Contracts.Locations;
using RideHailing.Contracts.Setup.Kafka;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// registed grpc clinet
builder.Services.AddGrpcClient<DriverLocator.DriverLocatorClient>(o =>
{
    o.Address = new Uri(builder.Configuration["Services:LocationService"]!);
});

// slq and redis
var connectionString = builder.Configuration["Database:DefaultConnection"]
    ?? throw new InvalidOperationException("Connection string 'DefaultConnection' is missing.");

builder.Services.AddSingleton<IDbConnectionFactory>(new SqlConnectionFactory(connectionString));

builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(
        builder.Configuration["Redis:ConnectionString"]!
    )
);

// grpc client
builder.Services.AddSingleton<IDriverLocator, GrpcDriverLocator>();

// kafka setup and options
builder.Services.AddKafka();
builder.Services.AddOptions<KafkaConsumerOptions>()
    .BindConfiguration(KafkaConsumerOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

// dispatch options
builder.Services
    .AddOptions<DispatchOptions>()
    .BindConfiguration(DispatchOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.Configure<OutboxRelayOptions>(o =>
    o.Topics.Add(new TopicDefinition(Topics.DispatchEvents, Topics.DispatchEventsPartitions)));

// dlq
builder.Services.AddSingleton<DeadLetterPublisher>();
builder.Services.AddHostedService<OutboxRelay>();

// channel
builder.Services.AddSingleton<IOfferSignal, OfferSignal>();
// redis driver reservation
builder.Services.AddSingleton<IDriverReservations, DriverReservations>();

builder.Services.AddScoped<TripCreatedHandler>();
builder.Services.AddScoped<TripCancelledHandler>();
builder.Services.AddScoped<IUnitOfWork, UnitOfWork>();

builder.Services.AddScoped<IInboxRepository, InboxRepository>();
builder.Services.AddScoped<IOutboxRepository, OutboxRepository>();

builder.Services.AddScoped<IRideMatchRepository, RideMatchRepository>();
builder.Services.AddScoped<IOfferAttemptRepository, OfferAttemptRepository>();
// light class acts as repository, is to publish outbox of expired ride match and to update RideMatch in db
builder.Services.AddScoped<IMatchFailer, MatchFailer>();
builder.Services.AddScoped<OfferMaker>();
builder.Services.AddScoped<OfferExpirer>();

builder.Services.AddScoped<AcceptOfferHandler>();
builder.Services.AddScoped<DeclineOfferHandler>();

// time
builder.Services.AddSingleton(TimeProvider.System);

// trip events worker TripCreated, TripCancelled
builder.Services.AddHostedService<TripEventsConsumer>();
// trip match validation worker, if match is timed out marks it as one
builder.Services.AddHostedService<MatchProgressWorker>();
// reads commited offers from channel, runs OfferMaker on every single onw
builder.Services.AddHostedService<OfferDispatcherWorker>();
// syncs redis and sql data in case redis looses it, runs once at startup and then every 30 seconds
builder.Services.AddHostedService<ReconcilerWorker>();


var app = builder.Build();

app.MapOfferEndpoints();

app.Run();
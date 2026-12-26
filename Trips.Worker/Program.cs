using RideHailing.BuildingBlocks.Data;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Inbox;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Outbox;
using RideHailing.BuildingBlocks.Outbox.Options;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Kafka;
using Trips.Worker.Messaging;
using Trips.Worker.Trips;
using Trips.Worker.Trips.Handlers;
using Trips.Worker.Trips.Handlers.Interfaces;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("TripServiceDb")
    ?? throw new InvalidOperationException("Connection string 'TripServiceDb' is missing.");

Console.WriteLine(connectionString);


builder.Services.AddKafka();
builder.Services.AddOptions<KafkaConsumerOptions>()
    .BindConfiguration("Kafka:Consumer")
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.Configure<OutboxRelayOptions>(o =>
    o.Topics.Add(new TopicDefinition(Topics.RideEvents, Topics.RideEventsPartitions)));

// time
builder.Services.AddSingleton(TimeProvider.System);

builder.Services.AddSingleton<IDbConnectionFactory>(new SqlConnectionFactory(connectionString));
builder.Services.AddScoped<IUnitOfWork, UnitOfWork>();

builder.Services.AddScoped<IInboxRepository, InboxRepository>();
builder.Services.AddScoped<IOutboxRepository, OutboxRepository>();
builder.Services.AddScoped<ITripRepository, TripRepository>();
// business reaction to the event
builder.Services.AddScoped<IEventHandler<RideRequested>, RideRequestedHandler>();
builder.Services.AddScoped<IEventHandler<RideCancelled>, RideCancelledHandler>();
builder.Services.AddScoped<IEventHandler<DriverAssigned>, DriverAssignedHandler>();
builder.Services.AddScoped<IEventHandler<MatchFailed>, MatchFailedHandler>();

// dlq and ride event worker
builder.Services.AddSingleton<DeadLetterPublisher>();
builder.Services.AddHostedService<RideEventsConsumer>();
builder.Services.AddHostedService<DispatchEventsConsumer>();
builder.Services.AddHostedService<OutboxRelay>();

var host = builder.Build();
host.Run();

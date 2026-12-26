using LocationService.Handlers;
using LocationService.Messaging;
using LocationService.Services;
using LocationService.Storege;
using LocationService.Workers;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.Contracts.Setup.Kafka;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddKafka();

builder.Services.AddGrpc();
builder.Services.AddGrpcReflection();
builder.Services.AddOptions<KafkaConsumerOptions>()
    .BindConfiguration(KafkaConsumerOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

// time
builder.Services.AddSingleton(TimeProvider.System);

builder.Services.AddSingleton<IDriverLocationStore, RedisDriverLocationStore>();
builder.Services.AddScoped<IDriverLocationHandler, DriverLocationHandler>();
builder.Services.AddSingleton<DeadLetterPublisher>();
builder.Services.AddHostedService<DriverLocationConsumer>();
builder.Services.AddHostedService<OfflineDriverSweeper>();

builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(
        builder.Configuration["Redis:ConnectionString"]!
    )
);

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapGrpcReflectionService();
}

var kafka = app.Services.GetRequiredService<IOptions<KafkaOptions>>().Value;
var consumerOptions = app.Services.GetRequiredService<IOptions<KafkaConsumerOptions>>().Value;

await KafkaConfig.EnsureTopicAsync(kafka.BootstrapServers, Topics.DriverLocations, Topics.DriverLocationsPartitions);
// dynamic changinf dlq and retry
await KafkaConfig.EnsureTopicAsync(kafka.BootstrapServers, Topics.DeadLetter(groupId: consumerOptions.GroupId, topic: Topics.DriverLocations), 1);
await KafkaConfig.EnsureTopicAsync(kafka.BootstrapServers, Topics.Retry(groupId: consumerOptions.GroupId, topic: Topics.DriverLocations), Topics.DriverLocationsPartitions);

app.MapGrpcService<DriverLocatorService>();

app.Run();
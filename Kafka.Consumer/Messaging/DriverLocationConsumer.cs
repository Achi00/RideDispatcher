using Confluent.Kafka;
using LocationService.Handlers;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Validations;
using RideHailing.Contracts.Setup.Kafka;
using RideHailing.Contracts.Setup.Driver;

namespace LocationService.Messaging
{
    public sealed class DriverLocationConsumer(
        IOptions<KafkaOptions> kafkaOptions,
        IOptions<KafkaConsumerOptions> consumerOptions,
        IServiceScopeFactory scopeFactory,
        DeadLetterPublisher deadLetters,
        ILogger<DriverLocationConsumer> logger) : KafkaConsumerService(kafkaOptions, consumerOptions, deadLetters, logger)
    {
        protected override string SourceTopic => Topics.DriverLocations;
        // starts from newest messages, we dont cate about old location messages!!
        protected override AutoOffsetReset OffsetReset => AutoOffsetReset.Latest;

        // for dlq replays
        protected override IEnumerable<string> SubscribedTopics => [SourceTopic, Topics.Retry(groupId: GroupId, topic: SourceTopic)];


        protected override async Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct)
        {
            // no header check, driver-locations message dont carry message-id/message-type header values
            var location = await DeserializeOrDeadLetterAsync<DriverLocation>(cr, l => l.Validate(), ct);

            if (location is null)
            {
                return;
            }

            await using var scope = scopeFactory.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<IDriverLocationHandler>().HandleAsync(location, ct);
        }
    }
}
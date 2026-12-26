using Confluent.Kafka;
using Dispatch.Worker.Trips.Handlers;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.Contracts.Trips;
using System.ComponentModel.DataAnnotations;
using RideHailing.BuildingBlocks.Validations;
using RideHailing.Contracts.Setup.Kafka;

namespace Dispatch.Worker.Messaging
{
    public sealed class TripEventsConsumer(IOptions<KafkaOptions> kafkaOptions,
        IOptions<KafkaConsumerOptions> consumerOptions,
        IServiceScopeFactory scopeFactory,
        DeadLetterPublisher deadLetters,
        ILogger<TripEventsConsumer> logger) : KafkaConsumerService(kafkaOptions, consumerOptions, deadLetters, logger)
    {
        protected override string SourceTopic => Topics.TripEvents;

        // threading and loops are handled in KafkaConsumerService, here we only deal with handlers
        protected override async Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct)
        {
            if (!TryReadMessageHeaders(cr, out var messageId, out var messageType))
            {
                await DeadLetters.PublishAsync(cr, SourceTopic,
                    new ValidationException("Missing or invalid message-id / message-type header"), ct);
                return;
            }

            switch (messageType)
            {
                case nameof(TripCreated):
                    var created = await DeserializeOrDeadLetterAsync<TripCreated>(cr, e => e.Validate(), ct);
                    if (created is null) return;

                    await using (var scope = scopeFactory.CreateAsyncScope())
                        await scope.ServiceProvider.GetRequiredService<TripCreatedHandler>().HandleAsync(messageId, created, ct);
                    break;

                case nameof(TripCancelled):
                    var cancelled = await DeserializeOrDeadLetterAsync<TripCancelled>(cr, e => e.Validate(), ct);
                    if (cancelled is null) return;

                    await using (var scope = scopeFactory.CreateAsyncScope())
                        await scope.ServiceProvider.GetRequiredService<TripCancelledHandler>().HandleAsync(messageId, cancelled, ct);
                    break;
                default:
                    Logger.LogDebug("Ignoring {MessageType} at p{Partition} o{Offset}",
                        messageType, cr.Partition.Value, cr.Offset.Value);
                    break;
            }
        }
    }
}

using Confluent.Kafka;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.BuildingBlocks.Validations;
using RideHailing.Contracts.Rides;
using RideHailing.Contracts.Setup.Kafka;
using System.ComponentModel.DataAnnotations;
using Trips.Worker.Trips.Handlers.Interfaces;

namespace Trips.Worker.Messaging
{
    // reads ride-events
    public sealed class RideEventsConsumer(
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<KafkaConsumerOptions> consumerOptions,
    IServiceScopeFactory scopeFactory,
    DeadLetterPublisher deadLetters,
    ILogger<RideEventsConsumer> logger) : KafkaConsumerService(kafkaOptions, consumerOptions, deadLetters, logger)
    {
        protected override string SourceTopic => Topics.RideEvents;

        // threading and loops are handled in KafkaConsumerService, here we only deal with handlers
        protected override async Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct)
        {
            // no identity or type permanent failure
            if (!TryReadMessageHeaders(cr, out var messageId, out var messageType))
            {
                await DeadLetters.PublishAsync(cr, SourceTopic,
                    new ValidationException("Missing or invalid message-id / message-type header"), ct);
                return;
            }

            switch (messageType)
            {
                case nameof(RideRequested):
                    var requested = await DeserializeOrDeadLetterAsync<RideRequested>(cr, e => e.Validate(), ct);
                    if (requested is null) return;

                    await using (var scope = scopeFactory.CreateAsyncScope())
                        await scope.ServiceProvider.GetRequiredService<IEventHandler<RideRequested>>().HandleAsync(messageId, requested, ct);
                    break;

                case nameof(RideCancelled):
                    var cancelled = await DeserializeOrDeadLetterAsync<RideCancelled>(cr, e => e.Validate(), ct);
                    if (cancelled is null) return;

                    await using (var scope = scopeFactory.CreateAsyncScope())
                        await scope.ServiceProvider.GetRequiredService<IEventHandler<RideCancelled>>().HandleAsync(messageId, cancelled, ct);
                    break;

                default:
                    Logger.LogDebug("Ignoring {MessageType} at p{Partition} o{Offset}",
                        messageType, cr.Partition.Value, cr.Offset.Value);
                    break;
            }
        }
    }
}

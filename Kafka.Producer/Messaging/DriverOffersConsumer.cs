using Confluent.Kafka;
using DriverSimulator.Channels;
using DriverSimulator.Offers.Services;
using DriverSimulator.Routing.Commands;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Kafka;
using RideHailing.Contracts.Dispatch.Drivers;
using RideHailing.Contracts.Dispatch.Offers;
using RideHailing.Contracts.Setup.Kafka;
using System.ComponentModel.DataAnnotations;

namespace DriverSimulator.Messaging
{
    public sealed class DriverOffersConsumer(
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<KafkaConsumerOptions> consumerOptions,
    DeadLetterPublisher deadLetters,
    OfferResponder responder,
    IDriverCommands driverCommands,
    ILogger<DriverOffersConsumer> logger)
    : KafkaConsumerService(kafkaOptions, consumerOptions, deadLetters, logger)
    {
        protected override string SourceTopic => Topics.DriverOffers;
        // start from latest incomeing messagec, dont need old ones
        protected override AutoOffsetReset OffsetReset => AutoOffsetReset.Latest;

        protected override async Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct)
        {
            if (!TryReadMessageHeaders(cr, out _, out var messageType))
            {
                await DeadLetters.PublishAsync(cr, SourceTopic,
                    new ValidationException("Missing or invalid message-id / message-type header"), ct);
                return;
            }

            // just logging no actions, no validations
            switch (messageType)
            {
                case nameof(DriverOffered):
                    var offered = await DeserializeOrDeadLetterAsync<DriverOffered>(cr, _ => { }, ct);
                    if (offered is null) return;

                    responder.OnOffered(offered);
                    Logger.LogInformation("{DriverId}: offered ride {RideId}, expires {ExpiresAt:HH:mm:ss}",
                        offered.DriverId, offered.RideId, offered.ExpiresAt);
                    break;

                case nameof(OfferWithdrawn):
                    var withdrawn = await DeserializeOrDeadLetterAsync<OfferWithdrawn>(cr, _ => { }, ct);
                    if (withdrawn is null) return;

                    responder.OnWithdrawn(withdrawn);
                    Logger.LogInformation("{DriverId}: offer for {RideId} withdrawn ({Reason})",
                        withdrawn.DriverId, withdrawn.RideId, withdrawn.Reason);
                    break;
                case nameof(DriverUnassigned):
                    var unassigned = await DeserializeOrDeadLetterAsync<DriverUnassigned>(cr, _ => { }, ct);
                    if (unassigned is null) return;
                    // send stop ride command for driver
                    driverCommands.Send(new StopRide(unassigned.DriverId, unassigned.RideId));
                    Logger.LogInformation("{DriverId}: unassigned from ride: {RideId}", unassigned.DriverId, unassigned.RideId);
                    break;

                default:
                    Logger.LogDebug("Ignoring {MessageType}", messageType);
                    break;
            }
        }
    }
}

using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RideHailing.Contracts.Setup.Kafka;
using System.ComponentModel.DataAnnotations;
using System.Text;
using System.Text.Json;

namespace RideHailing.BuildingBlocks.Kafka
{
    // builds consumer service which rans on its own thread
    // is more general for setup so can be used in future sonsumers, e.g: TripEventsConsumer will inherit it
    public abstract class KafkaConsumerService(
        IOptions<KafkaOptions> kafkaOptions,
        IOptions<KafkaConsumerOptions> consumerOptions,
        DeadLetterPublisher deadLetters,
        ILogger logger) : BackgroundService
    {
        private static readonly JsonSerializerOptions JsonOptions = new()
        {
            RespectRequiredConstructorParameters = true,
            RespectNullableAnnotations = true
        };

        /// <summary>The main topic. Used for the DLQ name.</summary>
        protected abstract string SourceTopic { get; }

        /// <summary>The main topic. Used for the retry topic name.</summary>
        protected string GroupId => consumerOptions.Value.GroupId;

        /// <summary>Everything to subscribe to. Override to add e.g. retry topic.</summary>
        protected virtual IEnumerable<string> SubscribedTopics => [SourceTopic];

        /// <summary>Handle one message. Throw for transient failures; dead-letter permanent ones.</summary>
        protected abstract Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct);
        /// <summary>Tells consumer where to start if no initial offset or previouse committed offser does not exists</summary>
        protected virtual AutoOffsetReset OffsetReset => AutoOffsetReset.Earliest;

        protected DeadLetterPublisher DeadLetters => deadLetters;
        protected ILogger Logger => logger;

        protected sealed override Task ExecuteAsync(CancellationToken stoppingToken) =>
            Task.Factory.StartNew(() => ConsumeLoop(stoppingToken), stoppingToken,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);

        private void ConsumeLoop(CancellationToken ct)
        {
            // validate if options provided fro group id
            if (string.IsNullOrWhiteSpace(consumerOptions.Value.GroupId))
            {
                throw new InvalidOperationException($"{GetType().Name}: Kafka:Consumer:GroupId is not configured.");
            }
                
            var config = new ConsumerConfig
            {
                BootstrapServers = kafkaOptions.Value.BootstrapServers,
                GroupId = consumerOptions.Value.GroupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
                EnableAutoOffsetStore = false,
                PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
            };

            using var consumer = new ConsumerBuilder<string, string>(config)
                .SetErrorHandler((_, e) => logger.LogError("Kafka error: {Reason} (fatal: {IsFatal})", e.Reason, e.IsFatal))
                .SetPartitionsAssignedHandler((_, parts) => logger.LogInformation("Assigned: [{Partitions}]", Format(parts)))
                .SetPartitionsRevokedHandler((_, parts) => logger.LogInformation("Revoked: [{Partitions}]", Format(parts.Select(p => p.TopicPartition))))
                .Build();

            consumer.Subscribe(SubscribedTopics);

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string> cr;
                    try
                    {
                        cr = consumer.Consume(ct);
                    }
                    catch (ConsumeException ex) when (!ex.Error.IsFatal)
                    {
                        logger.LogWarning(ex, "Consume error, continuing");
                        continue;
                    }

                    // the one sync -> async bridge, because we dont await, same as other consumer service
                    // because it runs on single thread should be fine
                    ProcessAsync(cr, ct).GetAwaiter().GetResult();
                    StoreOffset(consumer, cr);
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                consumer.Close();
            }
        }

        // ---------- helpers for derived classes ----------

        protected static bool TryReadMessageHeaders(ConsumeResult<string, string> cr, out Guid messageId, out string messageType)
        {
            messageId = Guid.Empty;
            messageType = "";
            return TryReadHeader(cr, "message-id", out var rawId) && Guid.TryParse(rawId, out messageId)
                && TryReadHeader(cr, "message-type", out messageType);
        }

        protected async Task<T?> DeserializeOrDeadLetterAsync<T>(
            ConsumeResult<string, string> cr, Action<T> validate, CancellationToken ct) where T : class
        {
            try
            {
                var evt = JsonSerializer.Deserialize<T>(cr.Message.Value, JsonOptions)
                          ?? throw new JsonException("Payload deserialized to null");
                validate(evt);
                return evt;
            }
            catch (Exception ex) when (ex is JsonException or ValidationException)
            {
                await deadLetters.PublishAsync(cr, SourceTopic, ex, ct);
                return null;
            }
        }

        private static bool TryReadHeader(ConsumeResult<string, string> cr, string key, out string value)
        {
            if (cr.Message.Headers is not null && cr.Message.Headers.TryGetLastBytes(key, out var bytes))
            {
                value = Encoding.UTF8.GetString(bytes);
                return true;
            }
            value = "";
            return false;
        }

        private void StoreOffset(IConsumer<string, string> consumer, ConsumeResult<string, string> cr)
        {
            try 
            { 
                consumer.StoreOffset(cr); 
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_State)
            {
                logger.LogWarning("Partition {Partition} revoked before storing offset {Offset}", cr.Partition.Value, cr.Offset.Value);
            }
        }

        private static string Format(IEnumerable<TopicPartition> parts) =>
            string.Join(", ", parts.Select(p => $"{p.Topic}[{p.Partition.Value}]"));
    }
}

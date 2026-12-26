using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RideHailing.Contracts.Setup.Kafka;
using System.Text;

namespace RideHailing.BuildingBlocks.Kafka
{
    // failed messages
    public sealed class DeadLetterPublisher
    {
        private readonly IProducer<string, string> _producer;
        private readonly IOptions<KafkaConsumerOptions> _consumerOptions;
        private readonly ILogger<DeadLetterPublisher> _logger;
        private readonly TimeProvider _timeProvider;
        public DeadLetterPublisher(
            IProducer<string, string> producer,
            IOptions<KafkaConsumerOptions> consumerOptions,
            ILogger<DeadLetterPublisher> logger,
            TimeProvider timeProvider)
        {
            _producer = producer;
            _consumerOptions = consumerOptions;
            _logger = logger;
            _timeProvider = timeProvider;
        }
        public async Task PublishAsync(ConsumeResult<string, string> cr, string sourceTopic, Exception error, CancellationToken ct)
        {
            var groupId = _consumerOptions.Value.GroupId;
            // kafka headers for metadata
            var dlqHeaders = new Headers();

            if (cr.Message.Headers is not null)
            {
                foreach (var header in cr.Message.Headers)
                {
                    dlqHeaders.Add(header.Key, header.GetValueBytes());
                }
            }

            Add(dlqHeaders, "dlq-original-topic", cr.Topic);
            Add(dlqHeaders, "dlq-original-partition", cr.Partition.Value.ToString());
            Add(dlqHeaders, "dlq-original-offset", cr.Offset.Value.ToString());
            Add(dlqHeaders, "dlq-consumer-group", _consumerOptions.Value.GroupId);
            Add(dlqHeaders, "dlq-error-type", error.GetType().FullName ?? "unknown");
            Add(dlqHeaders, "dlq-error-message", error.Message);
            Add(dlqHeaders, "dlq-failed-at", _timeProvider.GetUtcNow().ToString("O"));

            // produce message, even if it is for dead queue it is only way to move it away based on topic!!!
            await _producer.ProduceAsync(
                Topics.DeadLetter(_consumerOptions.Value.GroupId, sourceTopic),
                new Message<string, string>
                {
                    Key = cr.Message.Key,
                    Value = cr.Message.Value,
                    Headers = dlqHeaders
                }, ct);

            _logger.LogWarning("Sent to DLQ: {Topic} p{Partition} o{Offset} ({Error})",
                cr.Topic, cr.Partition.Value, cr.Offset.Value, error.Message);
        }
        // helper method to add header metadata with correct valie and key
        private static void Add(Headers h, string key, string value) => h.Add(key, Encoding.UTF8.GetBytes(value));
    }
}

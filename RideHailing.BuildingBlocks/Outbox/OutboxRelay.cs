using Confluent.Kafka;
using Dapper;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RideHailing.BuildingBlocks.Data.Interfaces;
using RideHailing.BuildingBlocks.Outbox.Options;
using RideHailing.Contracts.Setup.Kafka;
using System.Data.Common;
using System.Text;

namespace RideHailing.BuildingBlocks.Outbox
{
    // if Rides.Api reads RideServiceDb.OutboxMessages -> publishes to topic  ride-events
    // if Trips.Worker reads TripServiceDb.OutboxMessages -> publishes to topic  trip-events
    public sealed class OutboxRelay : BackgroundService
    {
        private readonly IDbConnectionFactory _connectionFactory;
        private readonly IProducer<string, string> _producer;
        private readonly ILogger<OutboxRelay> _logger;
        private readonly IOptions<OutboxRelayOptions> _relayOptions;
        private readonly IOptions<KafkaOptions> _kafkaOptions;

        // relay configuration fields
        private const string LockName = "outbox-relay";
        private const int BatchSize = 100;
        private static readonly TimeSpan IdleDelay = TimeSpan.FromSeconds(1);
        private static readonly TimeSpan StandbyDelay = TimeSpan.FromSeconds(5);
        // tracking failures for adjustable backoff timer
        private int _consecutiveFailures;


        public OutboxRelay(
            IDbConnectionFactory connectionFactory, 
            IProducer<string, string> producer, 
            ILogger<OutboxRelay> logger,
            IOptions<OutboxRelayOptions> relayOptions,
            IOptions<KafkaOptions> kafkaOptions)
        {
            _connectionFactory = connectionFactory;
            _producer = producer;
            _logger = logger;
            _relayOptions = relayOptions;
            _kafkaOptions = kafkaOptions;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // dedicated connection, lock lives exactly as long as this connection
                    await using var lockConnection = _connectionFactory.CreateConnection();
                    await lockConnection.OpenAsync(stoppingToken);

                    if (!await TryAcquireLockAsync(lockConnection))
                    {
                        // another instance is relaying
                        await Task.Delay(StandbyDelay, stoppingToken);
                        continue;
                    }

                    // lock aquired, publishes batch rows to producer/kafka
                    _logger.LogInformation("Acquired outbox relay lock");

                    // getting from options and config which topic it needs
                    // if kafka it down EnsureTopicAsync will throw and be catchd in outer loop and just logger, will be tryed again
                    foreach (var topic in _relayOptions.Value.Topics)
                    {
                        await KafkaConfig.EnsureTopicAsync(_kafkaOptions.Value.BootstrapServers, topic.Name, topic.Partitions);
                    }

                    await RelayLoopAsync(lockConnection, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // cancellation requested, normal exit
                    return;
                }
                catch (Exception ex)
                {
                    _logger.LogError("Outbox relay failed, retrying");
                    await Task.Delay(StandbyDelay, stoppingToken);
                }
            }
        }

        // tries to aquire application level lock, only one instance can aquire it, others wait
        private static async Task<bool> TryAcquireLockAsync(DbConnection connection)
        {
            var result = await connection.ExecuteScalarAsync<int>("""
            DECLARE @result INT;
            EXEC @result = sp_getapplock
                @Resource = @Resource, 
                @LockMode = 'Exclusive',
                @LockOwner = 'Session', 
                @LockTimeout = 0;
            SELECT @result;
            """, new { Resource = LockName });

            return result >= 0;
        }
        // TODO: add FailedAt permanent publish failures
        private async Task RelayLoopAsync(DbConnection connection, CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                // batches n amount of rows, only gets not processed messages, indexed in db, orderd by secuance for continuety
                var batch = (await connection.QueryAsync<OutboxMessage>("""
                SELECT TOP (@BatchSize)
                       Sequence, MessageId, Topic, MessageKey, Type, Payload,
                       CreatedAt, ProcessedAt, Attempts, LastError
                FROM dbo.OutboxMessages
                WHERE ProcessedAt IS NULL
                ORDER BY Sequence
                """, new { BatchSize })).ToList();

                // publish to broker
                var (published, failed)= await PublishBatchAsync(connection, batch, ct);

                // in case failed increase delay of waiting time
                if (failed)
                {
                    _consecutiveFailures++;
                    var delay = TimeSpan.FromSeconds(Math.Min(30, Math.Pow(2, _consecutiveFailures - 1)));
                    _logger.LogWarning("Publishing failing ({Failures} in a row), backing off {Delay}", _consecutiveFailures, delay);
                    await Task.Delay(delay, ct);
                    continue;
                }

                // reset for nex message
                _consecutiveFailures = 0;

                // compare count of published to original batch size, if not full batch wait(empty, failled...)
                // if full batch more is waiting probably, go again!!
                if (published < BatchSize)
                {
                    await Task.Delay(IdleDelay, ct);
                }
            }
        }

        // publish messages to broker
        private async Task<(int Published, bool Failed)> PublishBatchAsync(DbConnection connection, List<OutboxMessage> batch, CancellationToken ct)
        {
            var published = 0;

            foreach (var message in batch)
            {
                try
                {
                    await _producer.ProduceAsync(message.Topic, new Message<string, string>
                    {
                        Key = message.MessageKey,
                        Value = message.Payload,
                        Headers = new Headers
                        {
                            { "message-id", Encoding.UTF8.GetBytes(message.MessageId.ToString()) },
                            { "message-type", Encoding.UTF8.GetBytes(message.Type) }
                        }
                    }, ct);
                }
                catch (ProduceException<string, string> ex)
                {
                    // increment count of attempts on failure, success is attempt 1 as default, save error, avoid oversave limit to 2000 char max
                    await connection.ExecuteAsync("""
                    UPDATE dbo.OutboxMessages
                    SET Attempts = Attempts + 1, LastError = @Error
                    WHERE Sequence = @Sequence
                    """, new { message.Sequence, Error = ex.Message[..Math.Min(ex.Message.Length, 2000)] });

                    _logger.LogWarning(ex, "Publish failed for outbox {Sequence}; stopping batch to keep order", message.Sequence);
                    return (published, true);
                }

                // maked as proccessed in db after publishing to broker
                await connection.ExecuteAsync(
                    "UPDATE dbo.OutboxMessages SET ProcessedAt = SYSUTCDATETIME() WHERE Sequence = @Sequence",
                    new { message.Sequence });

                published++;
            }

            return (published, false);
        }
    }
}

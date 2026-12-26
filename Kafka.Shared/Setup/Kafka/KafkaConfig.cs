using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace RideHailing.Contracts.Setup.Kafka
{
    public static class KafkaConfig
    {
        public static async Task EnsureTopicAsync(string bootstrap, string name, int partitions)
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig
            {
                BootstrapServers = bootstrap,
            }).Build();

            try
            {
                await admin.CreateTopicsAsync(
                    new[] { new TopicSpecification { Name = name, NumPartitions = partitions, ReplicationFactor = 1 } },
                    // giving admin call timeout, so it wont wait long time before it fails
                    new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
            }
            catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
            {
                // get metadata by topic name, verifies existing topics, if passed partition count equals actual count
                var meta = admin.GetMetadata(name, TimeSpan.FromSeconds(10));
                var actual = meta.Topics.Single().Partitions.Count;
                if (actual != partitions)
                {
                    throw new InvalidOperationException($"Topic '{name}' has {actual} partitions, expected {partitions}.");
                }
                    
            }
        }
    }
}

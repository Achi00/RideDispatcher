using System.ComponentModel.DataAnnotations;

namespace RideHailing.Contracts.Setup.Kafka
{
    public sealed class KafkaOptions
    {
        public const string Section = "Kafka";
        [Required] public string BootstrapServers { get; init; } = "";
        public int MessageTimeoutMs { get; init; }
    }
}

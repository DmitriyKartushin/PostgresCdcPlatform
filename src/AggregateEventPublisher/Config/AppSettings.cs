namespace AggregateEventPublisher.Config;

public class AppSettings
{
    public KafkaSettings Kafka { get; set; } = new();
}

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string GroupId { get; set; } = "aggregate-event-publisher";
    public List<string> Topics { get; set; } = new();
    public string OutputTopic { get; set; } = "contract.events";
}

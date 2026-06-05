
namespace AggregateEventPublisher.Config;

public class AppSettings
{
    public string ConnectionString { get; set; } = string.Empty;
    public string Schema { get; set; } = "public";
    public KafkaSettings Kafka { get; set; } = new();
}

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string GroupId { get; set; } = "aggregate-event-publisher";
    public List<string> Topics { get; set; } = new();
    public string OutputTopic { get; set; } = "contract.events";
}

public class AggregateSettings
{
    public string Type { get; set; } = "contract";
    public string IdColumn { get; set; } = "contract_id";
}

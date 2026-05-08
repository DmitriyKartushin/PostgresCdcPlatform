namespace KafkaDbSinkRouter.Config;

public class AppSettings
{
    public string ConnectionString { get; set; } = string.Empty;
    public KafkaSettings Kafka { get; set; } = new();
}

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string GroupId { get; set; } = "kafka-db-sink-router";
    public List<string> Topics { get; set; } = new();
}

namespace PrimeCdcRouter.Config;

public class CdcSettings
{
    public ConnectionStrings ConnectionStrings { get; set; } = new();
    public KafkaSettings Kafka { get; set; } = new();
    public ReplicationSettings Replication { get; set; } = new();
    
    public string MappingFilePath { get; set; } = string.Empty;
}

public class ConnectionStrings
{
    public string Postgres { get; set; } = string.Empty;
}

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
}

public class ReplicationSettings
{
    public string SlotName { get; set; } = string.Empty;
    public string PublicationName { get; set; } = string.Empty;
    public string Plugin { get; set; } = "wal2json";
}

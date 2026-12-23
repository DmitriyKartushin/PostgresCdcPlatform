namespace KafkaDbSinkRouter.Config;

/// <summary>
/// Настройки KafkaDbSinkRouter из appsettings.json.
/// </summary>
public class AppSettings
{
    /// <summary>
    /// Провайдер целевой базы данных: "Mssql" (по умолчанию) или "Postgres".
    /// </summary>
    public string Provider { get; set; } = "Mssql";

    /// <summary>
    /// Строка подключения к IntegrationDB (MSSQL или PostgreSQL в зависимости от Provider).
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Настройки Kafka.
    /// </summary>
    public KafkaSettings Kafka { get; set; } = new();

    /// <summary>
    /// Настройки транзакционного outbox в Integration DB.
    /// </summary>
    public OutboxSettings Outbox { get; set; } = new();
}

/// <summary>
/// Настройки Kafka для KafkaDbSinkRouter.
/// </summary>
public class KafkaSettings
{
    /// <summary>
    /// Адреса брокеров Kafka.
    /// </summary>
    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>
    /// Consumer group.
    /// </summary>
    public string GroupId { get; set; } = "kafka-db-sink-router";

    /// <summary>
    /// Входные топики CDC.
    /// </summary>
    public List<string> Topics { get; set; } = new();

    /// <summary>
    /// DLQ-топик для необработанных сообщений.
    /// </summary>
    public string DlqTopic { get; set; } = "prime.cdc.dlq";
}

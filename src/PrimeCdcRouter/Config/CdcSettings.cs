namespace PrimeCdcRouter.Config;

/// <summary>
/// Настройки PrimeCdcRouter из appsettings.json.
/// </summary>
public class CdcSettings
{
    /// <summary>
    /// Строки подключения.
    /// </summary>
    public ConnectionStrings ConnectionStrings { get; set; } = new();

    /// <summary>
    /// Настройки Kafka.
    /// </summary>
    public KafkaSettings Kafka { get; set; } = new();

    /// <summary>
    /// Настройки логической репликации.
    /// </summary>
    public ReplicationSettings Replication { get; set; } = new();

    /// <summary>
    /// Путь к YAML-файлу маппинга таблиц (абсолютный или относительно каталога приложения).
    /// </summary>
    public string MappingFilePath { get; set; } = string.Empty;
}

/// <summary>
/// Строки подключения к базам данных.
/// </summary>
public class ConnectionStrings
{
    /// <summary>
    /// Строка подключения к PostgreSQL.
    /// </summary>
    public string Postgres { get; set; } = string.Empty;
}

/// <summary>
/// Настройки подключения к Kafka.
/// </summary>
public class KafkaSettings
{
    /// <summary>
    /// Адреса брокеров Kafka.
    /// </summary>
    public string BootstrapServers { get; set; } = string.Empty;
}

/// <summary>
/// Настройки логической репликации PostgreSQL.
/// </summary>
public class ReplicationSettings
{
    /// <summary>
    /// Имя replication slot.
    /// </summary>
    public string SlotName { get; set; } = string.Empty;

    /// <summary>
    /// Имя publication.
    /// </summary>
    public string PublicationName { get; set; } = string.Empty;

    /// <summary>
    /// Плагин логического декодирования (поддерживается только pgoutput).
    /// </summary>
    public string Plugin { get; set; } = "pgoutput";
}

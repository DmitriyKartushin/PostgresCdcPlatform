namespace AggregateEventPublisher.Config;

/// <summary>
/// Настройки AggregateEventPublisher.
/// </summary>
public class AppSettings
{
    /// <summary>
    /// Строка подключения к PostgreSQL.
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Схема PostgreSQL с таблицами домена.
    /// </summary>
    public string Schema { get; set; } = "public";

    /// <summary>
    /// Настройки Kafka.
    /// </summary>
    public KafkaSettings Kafka { get; set; } = new();
}

/// <summary>
/// Настройки Kafka для AggregateEventPublisher.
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
    public string GroupId { get; set; } = "aggregate-event-publisher";

    /// <summary>
    /// Входные топики CDC.
    /// </summary>
    public List<string> Topics { get; set; } = new();

    /// <summary>
    /// Выходной топик событий агрегатов.
    /// </summary>
    public string OutputTopic { get; set; } = "contract.events";

    /// <summary>
    /// DLQ-топик для необработанных сообщений.
    /// </summary>
    public string DlqTopic { get; set; } = "prime.cdc.dlq";

    /// <summary>
    /// Размер батча сообщений, читаемых consumer'ом за одну итерацию.
    /// Значение 0 или 1 отключает батчевую обработку (сообщения обрабатываются по одному).
    /// </summary>
    public int BatchSize { get; set; } = 1;

    /// <summary>
    /// Максимальное время ожидания заполнения батча после получения первого сообщения, миллисекунды.
    /// </summary>
    public int BatchTimeoutMs { get; set; } = 200;
}

/// <summary>
/// Настройки агрегата из секции aggregate YAML-конфигурации.
/// </summary>
public class AggregateSettings
{
    /// <summary>
    /// Тип агрегата.
    /// </summary>
    public string Type { get; set; } = "contract";

    /// <summary>
    /// Колонка с ID агрегата.
    /// </summary>
    public string IdColumn { get; set; } = "contract_id";
}

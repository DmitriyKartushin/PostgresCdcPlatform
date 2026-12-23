namespace KafkaDbSinkRouter.Config;

/// <summary>
/// Настройки outbox Integration DB: транзакционная запись изменений и событий для публикации.
/// </summary>
public class OutboxSettings
{
    /// <summary>
    /// Включён ли outbox (запись в таблицу outbox и фоновый публикатор).
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Продукт, для которого формируется outbox (по умолчанию "prime").
    /// Изменения других продуктов применяются к Integration DB без записи в outbox.
    /// </summary>
    public string Product { get; set; } = "prime";

    /// <summary>
    /// Тип агрегата для публикуемых событий (например, "contract").
    /// </summary>
    public string AggregateType { get; set; } = "contract";

    /// <summary>
    /// Колонка с ID агрегата (например, "contract_id").
    /// </summary>
    public string AggregateIdColumn { get; set; } = "contract_id";

    /// <summary>
    /// Топик, в который OutboxPublisher публикует конверты синхронизированных событий.
    /// </summary>
    public string Topic { get; set; } = "prime.synced";

    /// <summary>
    /// Размер батча записей outbox, забираемых за одну итерацию публикатора.
    /// </summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// Пауза между итерациями публикатора, если записей нет, миллисекунды.
    /// </summary>
    public int PollIntervalMs { get; set; } = 500;

    /// <summary>
    /// Максимальное число попыток публикации записи outbox до пометки dead.
    /// </summary>
    public int MaxAttempts { get; set; } = 10;

    /// <summary>
    /// Правила поиска ID агрегата по сущностям (аналог relations в AggregateEventPublisher).
    /// </summary>
    public Dictionary<string, OutboxRelation> Relations { get; set; } = new();
}

/// <summary>
/// Правило поиска ID агрегата для сущности (таблицы).
/// </summary>
public class OutboxRelation
{
    /// <summary>
    /// Первичный ключ исходной таблицы.
    /// </summary>
    public string PkColumn { get; set; } = string.Empty;

    /// <summary>
    /// Список JOIN'ов для построения SQL-запроса поиска ID агрегата.
    /// </summary>
    public List<OutboxRelationJoin> Joins { get; set; } = new();
}

/// <summary>
/// Описание JOIN'а для поиска ID агрегата в связанной таблице.
/// </summary>
public class OutboxRelationJoin
{
    /// <summary>
    /// Имя таблицы для JOIN (без схемы; схема берётся из product сообщения).
    /// </summary>
    public string Table { get; set; } = string.Empty;

    /// <summary>
    /// Алиас таблицы в JOIN (опционально).
    /// </summary>
    public string? Alias { get; set; }

    /// <summary>
    /// Условие ON (плейсхолдер {id} заменяется на @id).
    /// </summary>
    public string On { get; set; } = string.Empty;

    /// <summary>
    /// Дополнительное условие WHERE (плейсхолдер {id} заменяется на @id).
    /// </summary>
    public string? Where { get; set; }
}

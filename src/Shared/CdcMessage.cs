using System.Text.Json.Serialization;

namespace Shared;

/// <summary>
/// CDC-сообщение, публикуемое PrimeCdcRouter в Kafka.
/// </summary>
public class CdcMessage
{
    /// <summary>
    /// Идентификатор домена (продукта), например "prime".
    /// </summary>
    [JsonPropertyName("product")]
    public string Product { get; set; } = "prime";

    /// <summary>
    /// Имя сущности (таблицы) источника. Сериализуется в JSON как "entity".
    /// </summary>
    [JsonPropertyName("entity")]
    public string Entity { get; set; } = string.Empty;

    /// <summary>
    /// Псевдоним <see cref="Entity"/> для кода, который исторически использует имя Table.
    /// В JSON не сериализуется, чтобы не дублировать поле entity.
    /// </summary>
    [JsonIgnore]
    public string Table
    {
        get => Entity;
        set => Entity = value;
    }

    /// <summary>
    /// Тип операции: INSERT, UPDATE или DELETE.
    /// </summary>
    [JsonPropertyName("op")]
    public string Op { get; set; } = string.Empty;

    /// <summary>
    /// Бизнес-ключ записи (значения ключевых колонок с типами PostgreSQL).
    /// </summary>
    [JsonPropertyName("key")]
    public Dictionary<string, CdcField> Key { get; set; } = new();

    /// <summary>
    /// Состояние строки до изменения (если доступно).
    /// </summary>
    [JsonPropertyName("before")]
    public Dictionary<string, CdcField>? Before { get; set; }

    /// <summary>
    /// Состояние строки после изменения (null для DELETE).
    /// </summary>
    [JsonPropertyName("after")]
    public Dictionary<string, CdcField>? After { get; set; }

    /// <summary>
    /// Временная метка события в Unix-миллисекундах (UTC).
    /// </summary>
    [JsonPropertyName("ts_ms")]
    public long TsMs { get; set; }
}

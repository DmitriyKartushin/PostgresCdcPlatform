using Shared;

namespace PrimeCdcRouter.WAL;

/// <summary>
/// Вид значения колонки в кортеже pgoutput.
/// </summary>
public enum WalValueKind
{
    /// <summary>Значение передано в текстовом виде.</summary>
    Value,

    /// <summary>SQL NULL.</summary>
    Null,

    /// <summary>Неизменённое TOAST-значение (само значение в поток не передано).</summary>
    UnchangedToast
}

/// <summary>
/// Значение колонки, прочитанное из кортежа pgoutput.
/// </summary>
/// <param name="Kind">Вид значения.</param>
/// <param name="Text">Текстовое представление значения (только для <see cref="WalValueKind.Value"/>).</param>
public readonly record struct WalColumnValue(WalValueKind Kind, string? Text);

/// <summary>
/// Описание колонки отношения, необходимое для сопоставления значений кортежа.
/// </summary>
/// <param name="Name">Имя колонки.</param>
/// <param name="DataTypeId">OID типа PostgreSQL.</param>
public readonly record struct RelationColumn(string Name, uint DataTypeId);

/// <summary>
/// Чистые функции преобразования значений pgoutput-кортежей в <see cref="CdcField"/>.
/// Вынесены отдельно, чтобы покрывать обработку NULL/TOAST/исключений юнит-тестами.
/// </summary>
public static class WalRowMapper
{
    /// <summary>
    /// Маппинг OID типов PostgreSQL в человекочитаемые имена типов.
    /// </summary>
    public static readonly IReadOnlyDictionary<uint, string> PgTypeNames = new Dictionary<uint, string>
    {
        { 16, "boolean" },
        { 17, "bytea" },
        { 20, "bigint" },
        { 21, "smallint" },
        { 23, "integer" },
        { 25, "text" },
        { 700, "real" },
        { 701, "double precision" },
        { 1043, "character varying" },
        { 1082, "date" },
        { 1114, "timestamp without time zone" },
        { 1184, "timestamp with time zone" },
        { 1700, "numeric" },
        { 3802, "jsonb" },
        { 114, "json" },
    };

    /// <summary>
    /// Возвращает имя типа PostgreSQL по OID или "unknown-oid-{oid}", если тип неизвестен.
    /// </summary>
    /// <param name="dataTypeId">OID типа PostgreSQL.</param>
    public static string ResolveTypeName(uint dataTypeId)
        => PgTypeNames.TryGetValue(dataTypeId, out var name) ? name : $"unknown-oid-{dataTypeId}";

    /// <summary>
    /// Строит строку CDC-сообщения из колонок отношения и значений кортежа.
    /// NULL-колонки сохраняются как <see cref="CdcField"/> с Value=null; неизменённые TOAST-колонки пропускаются;
    /// исключённые колонки (Exclude) пропускаются.
    /// </summary>
    /// <param name="columns">Колонки отношения в порядке следования в кортеже.</param>
    /// <param name="values">Значения кортежа в том же порядке.</param>
    /// <param name="excludeColumns">Имена колонок, исключаемых из payload.</param>
    /// <exception cref="InvalidOperationException">Количество значений не совпадает с количеством колонок.</exception>
    public static Dictionary<string, CdcField> BuildRow(
        IReadOnlyList<RelationColumn> columns,
        IReadOnlyList<WalColumnValue> values,
        IReadOnlyCollection<string> excludeColumns)
    {
        EnsureColumnCount(columns, values);

        var result = new Dictionary<string, CdcField>(columns.Count);
        var excluded = excludeColumns as ISet<string> ?? new HashSet<string>(excludeColumns, StringComparer.Ordinal);

        for (var index = 0; index < columns.Count; index++)
        {
            var column = columns[index];
            if (excluded.Contains(column.Name))
                continue;

            var value = values[index];
            if (value.Kind == WalValueKind.UnchangedToast)
                continue;

            result[column.Name] = new CdcField
            {
                Value = value.Kind == WalValueKind.Null ? null : value.Text,
                Type = ResolveTypeName(column.DataTypeId)
            };
        }

        return result;
    }

    /// <summary>
    /// Строит ключ записи из колонок отношения и значений кортежа (например, KeyDeleteMessage),
    /// оставляя только колонки, перечисленные в keyColumns.
    /// NULL и неизменённые TOAST-значения в ключ не попадают.
    /// </summary>
    /// <param name="columns">Колонки отношения в порядке следования в кортеже.</param>
    /// <param name="values">Значения кортежа в том же порядке.</param>
    /// <param name="keyColumns">Имена ключевых колонок из маппинга.</param>
    /// <exception cref="InvalidOperationException">Количество значений не совпадает с количеством колонок.</exception>
    public static Dictionary<string, CdcField> BuildKey(
        IReadOnlyList<RelationColumn> columns,
        IReadOnlyList<WalColumnValue> values,
        IReadOnlyCollection<string> keyColumns)
    {
        EnsureColumnCount(columns, values);

        var keySet = keyColumns as ISet<string> ?? new HashSet<string>(keyColumns, StringComparer.Ordinal);
        var result = new Dictionary<string, CdcField>();

        for (var index = 0; index < columns.Count; index++)
        {
            var column = columns[index];
            if (!keySet.Contains(column.Name))
                continue;

            var value = values[index];
            if (value.Kind != WalValueKind.Value)
                continue;

            result[column.Name] = new CdcField
            {
                Value = value.Text,
                Type = ResolveTypeName(column.DataTypeId)
            };
        }

        return result;
    }

    private static void EnsureColumnCount(
        IReadOnlyList<RelationColumn> columns,
        IReadOnlyList<WalColumnValue> values)
    {
        if (columns.Count != values.Count)
        {
            throw new InvalidOperationException(
                $"Tuple column count ({values.Count}) does not match relation column count ({columns.Count}).");
        }
    }
}

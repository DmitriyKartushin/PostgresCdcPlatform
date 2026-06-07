using System.Globalization;

namespace Shared;

/// <summary>
/// Парсит timestamp в формате PostgreSQL pgoutput.
/// pgoutput возвращает timestamptz в формате "2026-06-01 16:05:00.123456+03"
/// (с пробелом вместо T и offset без двоеточия).
/// </summary>
public static class PostgresTimestampParser
{
    /// <summary>
    /// Набор PostgreSQL-типов, которые являются datetime.
    /// </summary>
    public static readonly HashSet<string> DateTimeTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        "timestamp without time zone",
        "timestamp with time zone",
        "timestamptz",
        "timestamp",
        "date",
        "time without time zone",
        "time with time zone",
        "timetz",
        "time",
        "interval",
    };

    /// <summary>
    /// Определяет, является ли тип PostgreSQL datetime-типом.
    /// </summary>
    public static bool IsDateTimeType(string pgType) => DateTimeTypes.Contains(pgType);

    /// <summary>
    /// Парсит timestamp в формате PostgreSQL pgoutput.
    /// </summary>
    public static bool TryParse(string value, out DateTime result)
    {
        result = default;

        if (string.IsNullOrEmpty(value) || value.Length < 10)
            return false;

        // Быстрая проверка: дата всегда начинается с YYYY-MM-DD
        if (value[4] != '-' || value[7] != '-')
            return false;

        // Нормализуем: заменяем первый пробел на T, добавляем :00 к offset
        var normalized = Normalize(value);

        // Пробуем распарсить с explicit форматами
        var culture = CultureInfo.InvariantCulture;
        var styles = DateTimeStyles.AdjustToUniversal;

        // Формат PostgreSQL timestamptz: yyyy-MM-ddTHH:mm:ss.ffffffzzz
        if (DateTime.TryParseExact(normalized,
                [
                    "yyyy-MM-ddTHH:mm:ss.ffffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.ffffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fffzzz",
                    "yyyy-MM-ddTHH:mm:ss.ffzzz",
                    "yyyy-MM-ddTHH:mm:ss.fzzz",
                    "yyyy-MM-ddTHH:mm:sszzz",
                    "yyyy-MM-ddTHH:mm:ss.ffffff",
                    "yyyy-MM-ddTHH:mm:ss.fffff",
                    "yyyy-MM-ddTHH:mm:ss.ffff",
                    "yyyy-MM-ddTHH:mm:ss.fff",
                    "yyyy-MM-ddTHH:mm:ss.ff",
                    "yyyy-MM-ddTHH:mm:ss.f",
                    "yyyy-MM-ddTHH:mm:ss",
                    "yyyy-MM-dd",
                ],
                culture, styles, out var dt))
        {
            result = dt;
            return true;
        }

        // Fallback: гибкий парсинг
        if (DateTime.TryParse(normalized, culture, styles, out var dtFallback))
        {
            result = dtFallback;
            return true;
        }

        return false;
    }

    /// <summary>
    /// Нормализует строку из PostgreSQL pgoutput в ISO 8601:
    ///   "2026-06-01 16:05:00.123456+03"   → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00.123456+0300" → "2026-06-01T16:05:00.123456+03:00"
    ///   "2026-06-01 16:05:00"             → "2026-06-01T16:05:00"
    ///   "2026-06-01"                      → "2026-06-01" (не меняется)
    /// </summary>
    public static string Normalize(string value)
    {
        // Заменяем первый пробел на 'T' (между датой и временем)
        var spaceIdx = value.IndexOf(' ');
        string result;
        if (spaceIdx > 0)
        {
            result = string.Concat(value.AsSpan(0, spaceIdx), "T", value.AsSpan(spaceIdx + 1));
        }
        else
        {
            // Нет пробела — либо ISO-8601 с 'T', либо чистая дата YYYY-MM-DD
            return value;
        }

        // Нормализуем timezone offset в формат +HH:MM
        var len = result.Length;
        if (len >= 3)
        {
            // Ищем последний '+' (timezone offset, после даты)
            var plusPos = result.LastIndexOf('+');
            if (plusPos > 10)
            {
                var offsetLen = len - plusPos;
                if (offsetLen == 3) // +03 → +03:00
                {
                    return result + ":00";
                }
                if (offsetLen == 5) // +0300 → +03:00
                {
                    return result.Insert(plusPos + 3, ":");
                }
                // offsetLen == 6 (+03:00) — уже корректный формат
            }

            // Ищем последний '-' ПОСЛЕ даты (позиция > 10), это timezone offset
            var minusPos = result.LastIndexOf('-');
            if (minusPos > 10)
            {
                var offsetLen = len - minusPos;
                if (offsetLen == 3) // -03 → -03:00
                {
                    return result + ":00";
                }
                if (offsetLen == 5) // -0300 → -03:00
                {
                    return result.Insert(minusPos + 3, ":");
                }
                // offsetLen == 6 (-03:00) — уже корректный формат
            }
        }

        return result;
    }
}
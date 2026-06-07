using System.Text.Json;
using System.Text.Json.Serialization;

namespace Shared;

/// <summary>
/// Кастомный конвертер для <see cref="CdcField"/>.
/// При сериализации пишет value как нативный JSON-тип.
/// При десериализации читает value как конкретный тип (string, long, double, bool, null),
/// а не как JsonElement.
/// </summary>
public class CdcFieldJsonConverter : JsonConverter<CdcField>
{
    public override CdcField? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
            return null;

        string? type = null;
        object? value = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
                break;

            if (reader.TokenType != JsonTokenType.PropertyName)
                continue;

            var propertyName = reader.GetString();
            reader.Read();

            switch (propertyName)
            {
                case "value":
                    value = ReadValue(ref reader);
                    break;

                case "type":
                    type = reader.TokenType == JsonTokenType.String
                        ? reader.GetString()
                        : null;
                    break;

                default:
                    reader.Skip();
                    break;
            }
        }

        return new CdcField
        {
            Value = value,
            Type = type
        };
    }

    public override void Write(Utf8JsonWriter writer, CdcField value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();

        writer.WritePropertyName("value");
        WriteValue(writer, value.Value, options);

        writer.WriteString("type", value.Type);

        writer.WriteEndObject();
    }

    private static object? ReadValue(ref Utf8JsonReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.String:
                return reader.GetString();

            case JsonTokenType.Number:
                if (reader.TryGetInt64(out var longVal))
                    return longVal;
                return reader.GetDouble();

            case JsonTokenType.True:
                return true;

            case JsonTokenType.False:
                return false;

            case JsonTokenType.Null:
                return null;

            case JsonTokenType.StartObject:
            case JsonTokenType.StartArray:
                // Для сложных типов (jsonb, массивы) — читаем как JsonElement
                using (var doc = JsonDocument.ParseValue(ref reader))
                {
                    return doc.RootElement.Clone();
                }

            default:
                return null;
        }
    }

    private static void WriteValue(Utf8JsonWriter writer, object? value, JsonSerializerOptions options)
    {
        switch (value)
        {
            case null:
                writer.WriteNullValue();
                break;

            case string str:
                writer.WriteStringValue(str);
                break;

            case int i:
                writer.WriteNumberValue(i);
                break;

            case long l:
                writer.WriteNumberValue(l);
                break;

            case short s:
                writer.WriteNumberValue(s);
                break;

            case byte b:
                writer.WriteNumberValue(b);
                break;

            case float f:
                writer.WriteNumberValue(f);
                break;

            case double d:
                writer.WriteNumberValue(d);
                break;

            case decimal m:
                writer.WriteNumberValue(m);
                break;

            case bool b:
                writer.WriteBooleanValue(b);
                break;

            case JsonElement je:
                // Для jsonb/массивов — копируем как есть
                je.WriteTo(writer);
                break;

            default:
                // Fallback: сериализуем через стандартный механизм
                JsonSerializer.Serialize(writer, value, value.GetType(), options);
                break;
        }
    }
}
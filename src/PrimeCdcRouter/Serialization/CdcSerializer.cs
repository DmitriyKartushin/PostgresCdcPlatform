using System.Text.Json;
using Shared;

namespace PrimeCdcRouter.Serialization;

public static class CdcSerializer
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };

    public static string Serialize(CdcMessage message)
    {
        return JsonSerializer.Serialize(message, JsonOptions);
    }

    public static CdcMessage Deserialize(string json)
    {
        return JsonSerializer.Deserialize<CdcMessage>(json, JsonOptions)
               ?? throw new InvalidOperationException("Failed to deserialize CDC message");
    }
}

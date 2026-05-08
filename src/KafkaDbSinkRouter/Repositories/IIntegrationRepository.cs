using System.Data;

namespace KafkaDbSinkRouter.Repositories;

public interface IIntegrationRepository
{
    Task UpsertAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, CancellationToken ct = default);
    Task DeleteAsync(string schema, string tableName, Dictionary<string, object> key, CancellationToken ct = default);
}

namespace KafkaDbSinkRouter.Repositories;

public interface IIntegrationRepository
{
    Task InsertAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, Dictionary<string, string>? columnTypes, CancellationToken ct = default);
    Task UpdateAsync(string schema, string tableName, Dictionary<string, object?> data, Dictionary<string, object> key, Dictionary<string, string>? columnTypes, CancellationToken ct = default);
    Task DeleteAsync(string schema, string tableName, Dictionary<string, object> key, CancellationToken ct = default);
}

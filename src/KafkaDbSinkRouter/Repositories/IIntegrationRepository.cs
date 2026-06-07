using Shared;

namespace KafkaDbSinkRouter.Repositories;

public interface IIntegrationRepository
{
    Task InsertAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
    Task UpdateAsync(string schema, string tableName, Dictionary<string, CdcField> data, Dictionary<string, CdcField> key, CancellationToken ct = default);
    Task DeleteAsync(string schema, string tableName, Dictionary<string, CdcField> key, CancellationToken ct = default);
}

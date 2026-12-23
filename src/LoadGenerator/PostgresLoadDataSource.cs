using Npgsql;
using NpgsqlTypes;

namespace LoadGenerator;

/// <summary>
/// Генератор нагрузки в PostgreSQL (<c>prime_db</c>): в каждой фазе выполняет пакет из трёх
/// запросов (contracts → accounts → payments) в одной транзакции. Все строки цикла помечены
/// уникальным <c>product_code</c>-маркером.
/// </summary>
public sealed class PostgresLoadDataSource : ILoadDataSource
{
    private static readonly string[] InsertCommands =
    {
        """
        INSERT INTO prime.contracts (product_code, participant_id, status)
        SELECT @marker, 900000 + g, 'pending'
        FROM generate_series(1, @rows) AS g
        """,
        """
        INSERT INTO prime.accounts (contract_id, account_type, status)
        SELECT c.contract_id, 'load', 'active'
        FROM prime.contracts c
        WHERE c.product_code = @marker
        """,
        """
        INSERT INTO prime.payments (account_id, external_ref, amount)
        SELECT a.account_id, @marker, 100.00
        FROM prime.accounts a
        JOIN prime.contracts c ON c.contract_id = a.contract_id
        WHERE c.product_code = @marker AND a.account_type = 'load'
        """
    };

    private static readonly string[] UpdateCommands =
    {
        """
        UPDATE prime.contracts
        SET status = 'active', updated_at = NOW()
        WHERE product_code = @marker
        """,
        """
        UPDATE prime.accounts
        SET status = 'blocked'
        WHERE account_type = 'load'
          AND contract_id IN (SELECT contract_id FROM prime.contracts WHERE product_code = @marker)
        """,
        """
        UPDATE prime.payments
        SET amount = amount + 1.00
        WHERE account_id IN (
            SELECT a.account_id
            FROM prime.accounts a
            JOIN prime.contracts c ON c.contract_id = a.contract_id
            WHERE c.product_code = @marker AND a.account_type = 'load'
        )
        """
    };

    private static readonly string[] DeleteCommands =
    {
        """
        DELETE FROM prime.payments
        WHERE account_id IN (
            SELECT a.account_id
            FROM prime.accounts a
            JOIN prime.contracts c ON c.contract_id = a.contract_id
            WHERE c.product_code = @marker AND a.account_type = 'load'
        )
        """,
        """
        DELETE FROM prime.accounts
        WHERE account_type = 'load'
          AND contract_id IN (SELECT contract_id FROM prime.contracts WHERE product_code = @marker)
        """,
        """
        DELETE FROM prime.contracts
        WHERE product_code = @marker
        """
    };

    private readonly string _connectionString;

    /// <summary>
    /// Создаёт источник данных для генератора нагрузки.
    /// </summary>
    /// <param name="connectionString">Строка подключения к PostgreSQL (<c>prime_db</c>).</param>
    /// <exception cref="ArgumentException">Строка подключения пустая.</exception>
    public PostgresLoadDataSource(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new ArgumentException("Connection string must not be empty", nameof(connectionString));

        _connectionString = connectionString;
    }

    /// <inheritdoc />
    public Task<long> InsertAsync(string marker, int rows, CancellationToken cancellationToken = default)
        => ExecuteBatchAsync(InsertCommands, marker, rows, cancellationToken);

    /// <inheritdoc />
    public Task<long> UpdateAsync(string marker, CancellationToken cancellationToken = default)
        => ExecuteBatchAsync(UpdateCommands, marker, null, cancellationToken);

    /// <inheritdoc />
    public Task<long> DeleteAsync(string marker, CancellationToken cancellationToken = default)
        => ExecuteBatchAsync(DeleteCommands, marker, null, cancellationToken);

    private async Task<long> ExecuteBatchAsync(
        IReadOnlyList<string> statements,
        string marker,
        int? rows,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var batch = new NpgsqlBatch(connection, transaction);

        foreach (var statement in statements)
        {
            var command = new NpgsqlBatchCommand(statement);
            command.Parameters.Add(new NpgsqlParameter("@marker", NpgsqlDbType.Text) { Value = marker });
            if (rows.HasValue)
                command.Parameters.Add(new NpgsqlParameter("@rows", NpgsqlDbType.Integer) { Value = rows.Value });

            batch.BatchCommands.Add(command);
        }

        var affected = await batch.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return affected;
    }
}

using System.Text.Json;
using Confluent.Kafka;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Outbox;
using KafkaDbSinkRouter.Repositories;
using Moq;
using Shared;
using Shared.Observability;

namespace KafkaDbSinkRouter.Tests;

public class OutboxTests
{
    private static CdcMetrics CreateMetrics() => new("kafka-db-sink-router");

    private static OutboxSettings CreateSettings() => new()
    {
        Enabled = true,
        Product = "prime",
        AggregateType = "contract",
        AggregateIdColumn = "contract_id",
        Topic = "prime.synced",
        BatchSize = 10,
        MaxAttempts = 3,
        Relations = new Dictionary<string, OutboxRelation>
        {
            ["contracts"] = new() { PkColumn = "contract_id" },
            ["accounts"] = new() { PkColumn = "account_id" },
            ["payments"] = new()
            {
                PkColumn = "payment_id",
                Joins =
                {
                    new OutboxRelationJoin
                    {
                        Table = "accounts",
                        Alias = "a",
                        On = "a.account_id = payments.account_id",
                        Where = "payments.payment_id = {id}"
                    }
                }
            }
        }
    };

    // ===== OutboxBackoff =====

    [Fact]
    public void OutboxBackoff_ShouldGrowExponentiallyAndCap()
    {
        Assert.Equal(TimeSpan.FromSeconds(1), OutboxBackoff.ForAttempts(1));
        Assert.Equal(TimeSpan.FromSeconds(2), OutboxBackoff.ForAttempts(2));
        Assert.Equal(TimeSpan.FromSeconds(4), OutboxBackoff.ForAttempts(3));
        Assert.Equal(OutboxBackoff.MaxDelay, OutboxBackoff.ForAttempts(100));
    }

    // ===== OutboxResolver =====

    [Fact]
    public void IsOutboxEnabled_ChecksProductAndRelationConfiguration()
    {
        var settings = CreateSettings();
        var message = new CdcMessage { Product = "prime", Entity = "contracts" };

        Assert.True(OutboxResolver.IsOutboxEnabled(message, settings));
        Assert.False(OutboxResolver.IsOutboxEnabled(new CdcMessage { Product = "flex", Entity = "contracts" }, settings));
        Assert.False(OutboxResolver.IsOutboxEnabled(new CdcMessage { Product = "prime", Entity = "unknown" }, settings));
        Assert.False(OutboxResolver.IsOutboxEnabled(message, new OutboxSettings { Enabled = false, Relations = settings.Relations }));
        Assert.False(OutboxResolver.IsOutboxEnabled(message, null));
    }

    [Fact]
    public void ExtractAggregateIdFromRow_PrefersAfterThenBeforeThenKey()
    {
        var after = new Dictionary<string, CdcField> { ["contract_id"] = new() { Value = 10L, Type = "bigint" } };
        var before = new Dictionary<string, CdcField> { ["contract_id"] = new() { Value = 20L, Type = "bigint" } };
        var key = new Dictionary<string, CdcField> { ["contract_id"] = new() { Value = 30L, Type = "bigint" } };

        Assert.Equal(10L, OutboxResolver.ExtractAggregateIdFromRow(
            new CdcMessage { After = after, Before = before, Key = key }, "contract_id"));
        Assert.Equal(20L, OutboxResolver.ExtractAggregateIdFromRow(
            new CdcMessage { Before = before, Key = key }, "prime.contract_id"));
        Assert.Equal(30L, OutboxResolver.ExtractAggregateIdFromRow(
            new CdcMessage { Key = key }, "contract_id"));
        Assert.Null(OutboxResolver.ExtractAggregateIdFromRow(
            new CdcMessage { Key = new Dictionary<string, CdcField>() }, "contract_id"));
    }

    [Fact]
    public void NormalizeAggregateId_ConvertsIntegerLikeValuesToLong()
    {
        Assert.Equal(123L, OutboxResolver.NormalizeAggregateId("123"));
        Assert.Equal(123L, OutboxResolver.NormalizeAggregateId(123));
        Assert.Equal(123L, OutboxResolver.NormalizeAggregateId(123.0));
    }

    [Fact]
    public void NormalizeAggregateId_HandlesJsonElementAndNull()
    {
        using var doc = JsonDocument.Parse("123");
        Assert.Equal(123L, OutboxResolver.NormalizeAggregateId(doc.RootElement.Clone()));
        Assert.Null(OutboxResolver.NormalizeAggregateId(null));
        Assert.Equal("abc", OutboxResolver.NormalizeAggregateId("abc"));
    }

    [Fact]
    public void BuildLookupSql_WithoutJoins_UsesSchemaQuotedTableAndIdCondition()
    {
        var settings = CreateSettings();
        var relation = settings.Relations["contracts"];

        var mssql = OutboxResolver.BuildLookupSql("prime", "contracts", relation, "contract_id", postgres: false);
        Assert.Contains("SELECT contract_id FROM [prime].[contracts]", mssql);
        Assert.Contains("contracts.contract_id = @id", mssql);

        var pg = OutboxResolver.BuildLookupSql("prime", "contracts", relation, "contract_id", postgres: true);
        Assert.Contains("SELECT \"contract_id\" FROM \"prime\".\"contracts\"", pg);
    }

    [Fact]
    public void BuildLookupSql_WithJoins_ReplacesIdPlaceholderAndKeepsWhere()
    {
        var relation = CreateSettings().Relations["payments"];

        var mssql = OutboxResolver.BuildLookupSql("prime", "payments", relation, "contract_id", postgres: false);
        Assert.Contains("SELECT contract_id FROM [prime].[payments]", mssql);
        Assert.Contains("JOIN [prime].[accounts] AS a ON a.account_id = payments.account_id", mssql);
        Assert.Contains("WHERE payments.payment_id = @id", mssql);

        var pg = OutboxResolver.BuildLookupSql("prime", "payments", relation, "contract_id", postgres: true);
        Assert.Contains("JOIN \"prime\".\"accounts\" AS \"a\" ON a.account_id = payments.account_id", pg);
        Assert.Contains("WHERE payments.payment_id = @id", pg);
    }

    [Fact]
    public void SerializeEnvelope_ContainsAggregateIdSourcePositionAndCdcMessage()
    {
        var settings = CreateSettings();
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField> { ["account_id"] = new() { Value = 5L } }
        };

        var json = OutboxResolver.SerializeEnvelope(message, 42L, settings, new CdcSourcePosition("prime.cdc", 0, 7));
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.Equal("contract", root.GetProperty("aggregateType").GetString());
        Assert.Equal(42L, root.GetProperty("aggregateId").GetInt64());
        Assert.Equal("prime.cdc", root.GetProperty("sourceTopic").GetString());
        Assert.Equal(0, root.GetProperty("sourcePartition").GetInt32());
        Assert.Equal(7L, root.GetProperty("sourceOffset").GetInt64());
        Assert.Equal("accounts", root.GetProperty("cdc").GetProperty("entity").GetString());
        Assert.Equal("DELETE", root.GetProperty("cdc").GetProperty("op").GetString());
    }

    // ===== SQL outbox (MSSQL / PostgreSQL) =====

    [Fact]
    public void IntegrationRepository_OutboxSql_UsesIdempotentInsertAndSkipLockedClaim()
    {
        var insert = IntegrationRepository.BuildOutboxInsertSql();
        Assert.Contains("INSERT INTO [prime].[outbox]", insert);
        Assert.Contains("WHERE NOT EXISTS", insert);
        Assert.Contains("@sourceTopic", insert);

        var claim = IntegrationRepository.BuildOutboxClaimSql();
        Assert.Contains("READPAST", claim);
        Assert.Contains("UPDLOCK", claim);
        Assert.Contains("attempts = attempts + 1", claim);
        Assert.Contains("OUTPUT inserted.outbox_id", claim);
        Assert.Contains("processed_at IS NULL", claim);
        Assert.Contains("dead_at IS NULL", claim);
    }

    [Fact]
    public void PostgresIntegrationRepository_OutboxSql_UsesOnConflictAndSkipLocked()
    {
        var insert = PostgresIntegrationRepository.BuildOutboxInsertSql();
        Assert.Contains("INSERT INTO \"prime\".\"outbox\"", insert);
        Assert.Contains("ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING", insert);

        var claim = PostgresIntegrationRepository.BuildOutboxClaimSql();
        Assert.Contains("FOR UPDATE SKIP LOCKED", claim);
        Assert.Contains("attempts = o.attempts + 1", claim);
        Assert.Contains("RETURNING", claim);
        Assert.Contains("processed_at IS NULL", claim);
    }

    // ===== OutboxPublisher =====

    [Fact]
    public async Task OutboxPublisher_ProcessOnce_PublishesMessageAndMarksProcessed()
    {
        var store = new Mock<IOutboxStore>();
        var producer = new Mock<IProducer<string, string>>();
        var message = new OutboxMessage
        {
            OutboxId = 1,
            AggregateType = "contract",
            AggregateId = "42",
            EventType = "INSERT",
            SourceEntity = "contracts",
            Payload = "{}",
            Attempts = 1
        };
        store.Setup(s => s.ClaimAsync(10, 3, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new[] { message });
        producer.Setup(p => p.ProduceAsync(
                "prime.synced",
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeliveryResult<string, string>
            {
                Topic = "prime.synced",
                Partition = new Partition(0),
                Offset = new Offset(1),
                Message = new Message<string, string> { Key = "42", Value = "{}" }
            });

        var publisher = new OutboxPublisher(
            store.Object,
            CreateSettings(),
            producer.Object,
            TestLogger.Create<OutboxPublisher>(),
            CreateMetrics());

        var claimed = await publisher.ProcessOnceAsync(CancellationToken.None);

        Assert.Equal(1, claimed);
        producer.Verify(p => p.ProduceAsync(
            "prime.synced",
            It.Is<Message<string, string>>(m => m.Key == "42" && m.Value == "{}"),
            It.IsAny<CancellationToken>()), Times.Once);
        store.Verify(s => s.MarkProcessedAsync(1, It.IsAny<CancellationToken>()), Times.Once);
        store.Verify(s => s.MarkFailedAsync(
            It.IsAny<long>(), It.IsAny<int>(), It.IsAny<int>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task OutboxPublisher_ProcessOnce_OnPublishError_MarksFailedWithAttempts()
    {
        var store = new Mock<IOutboxStore>();
        var producer = new Mock<IProducer<string, string>>();
        var message = new OutboxMessage
        {
            OutboxId = 2,
            AggregateId = "42",
            Payload = "{}",
            Attempts = 1
        };
        store.Setup(s => s.ClaimAsync(10, 3, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new[] { message });
        producer.Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string, string>(
                new Error(ErrorCode.Local_MsgTimedOut, "timeout"),
                new DeliveryResult<string, string>()));

        var publisher = new OutboxPublisher(
            store.Object,
            CreateSettings(),
            producer.Object,
            TestLogger.Create<OutboxPublisher>(),
            CreateMetrics());

        await publisher.ProcessOnceAsync(CancellationToken.None);

        store.Verify(s => s.MarkFailedAsync(
            2, 1, 3, It.Is<string>(e => e.Contains("timeout")), It.IsAny<CancellationToken>()), Times.Once);
        store.Verify(s => s.MarkProcessedAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()), Times.Never);
    }
}

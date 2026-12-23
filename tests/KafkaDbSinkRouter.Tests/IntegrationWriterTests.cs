using KafkaDbSinkRouter.Outbox;
using KafkaDbSinkRouter.Repositories;
using KafkaDbSinkRouter.Writers;
using Moq;
using Shared;
using Shared.Observability;

namespace KafkaDbSinkRouter.Tests;

public class IntegrationWriterTests
{
    private static CdcMetrics CreateMetrics() => new("kafka-db-sink-router");

    private static Mock<IIntegrationRepository> CreateRepositoryMock(bool applied = true)
    {
        var mock = new Mock<IIntegrationRepository>();
        mock.Setup(r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ApplyResult { Applied = applied });
        return mock;
    }

    [Fact]
    public void Constructor_ShouldInitializeWithCorrectDependencies()
    {
        // Arrange & Act
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        // Assert
        Assert.NotNull(writer);
    }

    [Fact]
    public async Task WriteAsync_InsertOperation_ShouldCallApply()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 123 } },
                { "product_code", new CdcField { Value = "Prime.Family" } },
                { "status", new CdcField { Value = "active" } }
            }
        };

        // Act
        var written = await writer.WriteAsync(message);

        // Assert
        Assert.True(written);
        mockRepository.Verify(r => r.ApplyAsync(
            It.Is<CdcMessage>(m =>
                m.Product == "prime" &&
                m.Entity == "contracts" &&
                m.Op == "INSERT" &&
                m.After!["product_code"].Value!.ToString() == "Prime.Family"),
            null,
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_UpdateOperation_ShouldCallApply()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UPDATE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            Before = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } }, { "status", new CdcField { Value = "pending" } } },
            After = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } }, { "status", new CdcField { Value = "active" } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.ApplyAsync(
            It.Is<CdcMessage>(m =>
                m.Op == "UPDATE" &&
                m.After!["status"].Value!.ToString() == "active"),
            null,
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_DeleteOperation_ShouldCallApply()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            Before = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } }, { "status", new CdcField { Value = "active" } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.ApplyAsync(
            It.Is<CdcMessage>(m =>
                m.Op == "DELETE" &&
                m.Key["contract_id"].Value!.ToString() == "123"),
            null,
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_PassesSourcePositionToRepository()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());
        var position = new CdcSourcePosition("prime.cdc", 0, 42);

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } }
        };

        // Act
        await writer.WriteAsync(message, position);

        // Assert
        mockRepository.Verify(r => r.ApplyAsync(message, position, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task WriteAsync_WhenOutboxEnqueued_RecordsMetricAndReturnsTrue()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        mockRepository
            .Setup(r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ApplyResult { Applied = true, OutboxEnqueued = true, AggregateId = 123L });
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } }
        };

        // Act
        var written = await writer.WriteAsync(message, new CdcSourcePosition("prime.cdc", 0, 1));

        // Assert
        Assert.True(written);
    }

    [Fact]
    public async Task WriteAsync_UnknownOperation_ShouldNotCallRepository()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var loggerMock = new Mock<Microsoft.Extensions.Logging.ILogger<IntegrationWriter>>();
        var writer = new IntegrationWriter(mockRepository.Object, loggerMock.Object, CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UNKNOWN",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } }
        };

        // Act
        var written = await writer.WriteAsync(message);

        // Assert
        Assert.False(written);
        mockRepository.Verify(r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()), Times.Never);
        loggerMock.Verify(
            l => l.Log(
                Microsoft.Extensions.Logging.LogLevel.Information,
                It.IsAny<Microsoft.Extensions.Logging.EventId>(),
                It.IsAny<It.IsAnyType>(),
                It.IsAny<Exception?>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Never);
    }

    [Fact]
    public async Task WriteAsync_InsertWithoutRowData_ShouldSkipWithoutCallingRepository()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = null,
            Before = null
        };

        // Act
        var written = await writer.WriteAsync(message);

        // Assert
        Assert.False(written);
        mockRepository.Verify(
            r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task WriteAsync_UpdateWithoutRowData_ShouldSkipWithoutCallingRepository()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UPDATE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = null,
            Before = null
        };

        // Act
        var written = await writer.WriteAsync(message);

        // Assert
        Assert.False(written);
        mockRepository.Verify(
            r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task WriteAsync_WhenRepositoryThrows_ShouldRethrow()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        mockRepository
            .Setup(r => r.ApplyAsync(It.IsAny<CdcMessage>(), It.IsAny<CdcSourcePosition?>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("db error"));
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } }
        };

        // Act & Assert
        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.WriteAsync(message));
    }

    [Fact]
    public async Task WriteAsync_FlexProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "flex",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 999 } } },
            After = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 999 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.ApplyAsync(
            It.Is<CdcMessage>(m => m.Product == "flex" && m.Entity == "contracts"),
            null,
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_LegacyProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        var message = new CdcMessage
        {
            Product = "legacy",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 777 } } },
            After = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 777 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.ApplyAsync(
            It.Is<CdcMessage>(m => m.Product == "legacy" && m.Entity == "contracts"),
            null,
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_Update_ShouldLogBeforeAndAfterFields()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var loggerMock = new Mock<Microsoft.Extensions.Logging.ILogger<IntegrationWriter>>();
        var writer = new IntegrationWriter(mockRepository.Object, loggerMock.Object, CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UPDATE",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            Before = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 123 } },
                { "status", new CdcField { Value = "pending" } }
            },
            After = new Dictionary<string, CdcField>
            {
                { "contract_id", new CdcField { Value = 123 } },
                { "status", new CdcField { Value = "active" } }
            }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        loggerMock.Verify(
            l => l.Log(
                Microsoft.Extensions.Logging.LogLevel.Information,
                It.IsAny<Microsoft.Extensions.Logging.EventId>(),
                It.Is<It.IsAnyType>((v, _) =>
                    v.ToString()!.Contains("CDC synced:") &&
                    v.ToString()!.Contains("before={\"contract_id\":123,\"status\":\"pending\"}") &&
                    v.ToString()!.Contains("after={\"contract_id\":123,\"status\":\"active\"}")),
                It.IsAny<Exception?>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_Insert_ShouldLogNullBeforeAndAfterFields()
    {
        // Arrange
        var mockRepository = CreateRepositoryMock();
        var loggerMock = new Mock<Microsoft.Extensions.Logging.ILogger<IntegrationWriter>>();
        var writer = new IntegrationWriter(mockRepository.Object, loggerMock.Object, CreateMetrics());

        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } },
            After = new Dictionary<string, CdcField> { { "contract_id", new CdcField { Value = 123 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        loggerMock.Verify(
            l => l.Log(
                Microsoft.Extensions.Logging.LogLevel.Information,
                It.IsAny<Microsoft.Extensions.Logging.EventId>(),
                It.Is<It.IsAnyType>((v, _) =>
                    v.ToString()!.Contains("before=null") &&
                    v.ToString()!.Contains("after={\"contract_id\":123}")),
                It.IsAny<Exception?>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Once);
    }

    [Fact]
    public void FormatRowForLog_WithoutRow_ReturnsNullLiteral()
    {
        // Act & Assert
        Assert.Equal("null", IntegrationWriter.FormatRowForLog(null));
        Assert.Equal("{}", IntegrationWriter.FormatRowForLog(new Dictionary<string, CdcField>()));
    }

    [Fact]
    public void FormatRowForLog_WithFields_ReturnsCompactJsonOfValues()
    {
        // Arrange
        var row = new Dictionary<string, CdcField>
        {
            { "contract_id", new CdcField { Value = 123L, Type = "bigint" } },
            { "status", new CdcField { Value = "active", Type = "character varying" } },
            { "notes", new CdcField { Value = null, Type = "text" } }
        };

        // Act
        var formatted = IntegrationWriter.FormatRowForLog(row);

        // Assert
        Assert.Equal("{\"contract_id\":123,\"status\":\"active\",\"notes\":null}", formatted);
    }
}

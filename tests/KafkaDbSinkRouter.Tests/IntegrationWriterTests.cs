using KafkaDbSinkRouter.Repositories;
using KafkaDbSinkRouter.Writers;
using Moq;
using Shared;
using Shared.Observability;

namespace KafkaDbSinkRouter.Tests;

public class IntegrationWriterTests
{
    private static CdcMetrics CreateMetrics() => new("kafka-db-sink-router");

    [Fact]
    public void Constructor_ShouldInitializeWithCorrectDependencies()
    {
        // Arrange & Act
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());

        // Assert
        Assert.NotNull(writer);
    }

    [Fact]
    public async Task WriteAsync_InsertOperation_ShouldCallInsert()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.InsertAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, CdcField>>(d => 
                d["contract_id"].Value!.ToString() == "123" &&
                d["product_code"].Value!.ToString() == "Prime.Family" &&
                d["status"].Value!.ToString() == "active"),
            It.Is<Dictionary<string, CdcField>>(k => k["contract_id"].Value!.ToString() == "123"),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_UpdateOperation_ShouldCallUpdate()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.UpdateAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, CdcField>>(d => d["status"].Value!.ToString() == "active"),
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_DeleteOperation_ShouldCallDelete()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.DeleteAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, CdcField>>(k => k["contract_id"].Value!.ToString() == "123"),
            It.IsAny<CancellationToken>()),
            Times.Once);

        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task WriteAsync_UnknownOperation_ShouldNotCallRepository()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.DeleteAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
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
        var mockRepository = new Mock<IIntegrationRepository>();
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
            r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task WriteAsync_UpdateWithoutRowData_ShouldSkipWithoutCallingRepository()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
            r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task WriteAsync_WhenRepositoryThrows_ShouldRethrow()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        mockRepository
            .Setup(r => r.DeleteAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()))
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
    public async Task WriteAsync_InsertWithMultipleKeys_ShouldPassAllKeys()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());
        
        var message = new CdcMessage
        {
            Product = "flex",
            Entity = "payments",
            Op = "INSERT",
            Key = new Dictionary<string, CdcField>
            {
                { "payment_id", new CdcField { Value = 456 } },
                { "account_id", new CdcField { Value = 789 } }
            },
            After = new Dictionary<string, CdcField> { { "payment_id", new CdcField { Value = 456 } }, { "account_id", new CdcField { Value = 789 } }, { "amount", new CdcField { Value = 100.0 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(
            "flex",
            "payments",
            It.IsAny<Dictionary<string, CdcField>>(),
            It.Is<Dictionary<string, CdcField>>(k =>
                k["payment_id"].Value!.ToString() == "456" &&
                k["account_id"].Value!.ToString() == "789"),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_FlexProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.InsertAsync(
            "flex",
            "contracts",
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_LegacyProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        mockRepository.Verify(r => r.InsertAsync(
            "legacy",
            "contracts",
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_UpdateWithBeforeData_ShouldUseAfterData()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "UPDATE",
            Key = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 111 } } },
            Before = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 111 } }, { "balance", new CdcField { Value = 0.0 } } },
            After = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 111 } }, { "balance", new CdcField { Value = 500.0 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.UpdateAsync(
            "prime",
            "accounts",
            It.Is<Dictionary<string, CdcField>>(d => d["balance"].Value != null && d["balance"].Value!.ToString() == "500"),
            It.IsAny<Dictionary<string, CdcField>>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_DeleteWithBeforeData_ShouldNotCallInsertOrUpdate()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>(), CreateMetrics());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "DELETE",
            Key = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 111 } } },
            Before = new Dictionary<string, CdcField> { { "account_id", new CdcField { Value = 111 } }, { "balance", new CdcField { Value = 500.0 } } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.DeleteAsync(
            "prime",
            "accounts",
            It.Is<Dictionary<string, CdcField>>(k => k["account_id"].Value!.ToString() == "111"),
            It.IsAny<CancellationToken>()),
            Times.Once);

        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<Dictionary<string, CdcField>>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task WriteAsync_Update_ShouldLogBeforeAndAfterFields()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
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
        var mockRepository = new Mock<IIntegrationRepository>();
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

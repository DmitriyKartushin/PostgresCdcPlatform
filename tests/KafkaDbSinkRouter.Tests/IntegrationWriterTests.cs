using KafkaDbSinkRouter.Writers;
using KafkaDbSinkRouter.Repositories;
using Moq;
using Shared;

namespace KafkaDbSinkRouter.Tests;

public class IntegrationWriterTests
{
    [Fact]
    public void Constructor_ShouldInitializeWithCorrectDependencies()
    {
        // Arrange & Act
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());

        // Assert
        Assert.NotNull(writer);
    }

    [Fact]
    public async Task WriteAsync_InsertOperation_ShouldCallInsert()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, object> { { "contract_id", 123 } },
            After = new Dictionary<string, object?> 
            { 
                { "contract_id", 123 }, 
                { "product_code", "Prime.Family" },
                { "status", "active" }
            }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, object?>>(d => 
                d["contract_id"]!.ToString() == "123" &&
                d["product_code"]!.ToString() == "Prime.Family" &&
                d["status"]!.ToString() == "active"),
            It.Is<Dictionary<string, object>>(k => k["contract_id"]!.ToString() == "123"),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_UpdateOperation_ShouldCallUpdate()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UPDATE",
            Key = new Dictionary<string, object> { { "contract_id", 123 } },
            Before = new Dictionary<string, object?> { { "contract_id", 123 }, { "status", "pending" } },
            After = new Dictionary<string, object?> { { "contract_id", 123 }, { "status", "active" } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.UpdateAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, object?>>(d => d["status"]!.ToString() == "active"),
            It.IsAny<Dictionary<string, object>>(),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_DeleteOperation_ShouldCallDelete()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "DELETE",
            Key = new Dictionary<string, object> { { "contract_id", 123 } },
            Before = new Dictionary<string, object?> { { "contract_id", 123 }, { "status", "active" } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.DeleteAsync(
            "prime",
            "contracts",
            It.Is<Dictionary<string, object>>(k => k["contract_id"]!.ToString() == "123"),
            It.IsAny<CancellationToken>()),
            Times.Once);

        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task WriteAsync_UnknownOperation_ShouldNotCallRepository()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "contracts",
            Op = "UNKNOWN",
            Key = new Dictionary<string, object> { { "contract_id", 123 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.DeleteAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task WriteAsync_InsertWithMultipleKeys_ShouldPassAllKeys()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "flex",
            Entity = "payments",
            Op = "INSERT",
            Key = new Dictionary<string, object> 
            { 
                { "payment_id", 456 },
                { "operation_id", 789 }
            },
            After = new Dictionary<string, object?> { { "payment_id", 456 }, { "operation_id", 789 }, { "amount", 100.0 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(
            "flex",
            "payments",
            It.IsAny<Dictionary<string, object?>>(),
            It.Is<Dictionary<string, object>>(k => 
                k["payment_id"]!.ToString() == "456" &&
                k["operation_id"]!.ToString() == "789"),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_FlexProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "flex",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, object> { { "contract_id", 999 } },
            After = new Dictionary<string, object?> { { "contract_id", 999 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(
            "flex",
            "contracts",
            It.IsAny<Dictionary<string, object?>>(),
            It.IsAny<Dictionary<string, object>>(),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_LegacyProduct_ShouldUseCorrectSchema()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "legacy",
            Entity = "contracts",
            Op = "INSERT",
            Key = new Dictionary<string, object> { { "contract_id", 777 } },
            After = new Dictionary<string, object?> { { "contract_id", 777 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.InsertAsync(
            "legacy",
            "contracts",
            It.IsAny<Dictionary<string, object?>>(),
            It.IsAny<Dictionary<string, object>>(),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_UpdateWithBeforeData_ShouldUseAfterData()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "UPDATE",
            Key = new Dictionary<string, object> { { "account_id", 111 } },
            Before = new Dictionary<string, object?> { { "account_id", 111 }, { "balance", 0.0 } },
            After = new Dictionary<string, object?> { { "account_id", 111 }, { "balance", 500.0 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.UpdateAsync(
            "prime",
            "accounts",
            It.Is<Dictionary<string, object?>>(d => d["balance"] != null && d["balance"].ToString() == "500"),
            It.IsAny<Dictionary<string, object>>(),
            It.IsAny<Dictionary<string, string>?>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task WriteAsync_DeleteWithBeforeData_ShouldNotCallInsertOrUpdate()
    {
        // Arrange
        var mockRepository = new Mock<IIntegrationRepository>();
        var writer = new IntegrationWriter(mockRepository.Object, TestLogger.Create<IntegrationWriter>());
        
        var message = new CdcMessage
        {
            Product = "prime",
            Entity = "accounts",
            Op = "DELETE",
            Key = new Dictionary<string, object> { { "account_id", 111 } },
            Before = new Dictionary<string, object?> { { "account_id", 111 }, { "balance", 500.0 } }
        };

        // Act
        await writer.WriteAsync(message);

        // Assert
        mockRepository.Verify(r => r.DeleteAsync(
            "prime",
            "accounts",
            It.Is<Dictionary<string, object>>(k => k["account_id"]!.ToString() == "111"),
            It.IsAny<CancellationToken>()),
            Times.Once);

        mockRepository.Verify(r => r.InsertAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
        mockRepository.Verify(r => r.UpdateAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<Dictionary<string, object?>>(), It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>?>(), It.IsAny<CancellationToken>()), Times.Never);
    }
}

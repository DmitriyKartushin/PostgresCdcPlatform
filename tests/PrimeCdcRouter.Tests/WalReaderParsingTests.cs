using PrimeCdcRouter.WAL;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using Moq;
using Confluent.Kafka;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты для парсинга данных из test_decoding формата.
/// Использует reflection для тестирования приватного метода ParseTestDecodingData.
/// </summary>
public class WalReaderParsingTests
{
    private List<TableMapping> CreateDefaultMappings()
    {
        return new List<TableMapping>
        {
            new TableMapping 
            { 
                TableName = "contracts", 
                Entity = "contracts", 
                Key = new List<string> { "contract_id" },
                AggregateType = "contract",
                AggregateIdColumn = "contract_id"
            },
            new TableMapping 
            { 
                TableName = "payments", 
                Entity = "payments", 
                Key = new List<string> { "payment_id" },
                AggregateType = "contract",
                AggregateIdColumn = "contract_id"
            },
            new TableMapping 
            { 
                TableName = "accounts", 
                Entity = "accounts", 
                Key = new List<string> { "account_id" },
                AggregateType = "contract",
                AggregateIdColumn = "contract_id"
            },
            new TableMapping 
            { 
                TableName = "participants", 
                Entity = "participants", 
                Key = new List<string> { "participant_id" }
            }
        };
    }

    private WalReader CreateWalReader(List<TableMapping>? mappings = null)
    {
        var replicationSettings = new ReplicationSettings { SlotName = "prime_slot" };
        
        return new WalReader(
            "host=localhost dbname=prime",
            replicationSettings,
            mappings ?? CreateDefaultMappings(),
            new KafkaPublisher("localhost:9092", "prime.cdc", TestLogger.Instance),
            TestLogger.Instance);
    }

    [Fact]
    public void ParseTestDecodingData_InsertContract_ShouldReturnCdcMessage()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.contracts: INSERT: contract_id[bigint]:1 product_code[character varying]:'Prime.Family' status[character varying]:'active'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("prime", result!.Product);
        Assert.Equal("contracts", result.Entity);
        Assert.Equal("INSERT", result.Op);
        Assert.Equal("1", result.Key["contract_id"].ToString());
        Assert.NotNull(result.After);
        Assert.Equal("1", result.After!["contract_id"].ToString());
        Assert.Equal("Prime.Family", result.After!["product_code"]);
        Assert.Equal("active", result.After!["status"]);
        Assert.NotNull(result.Aggregate);
        Assert.Equal("contract", result.Aggregate.Type);
    }

    [Fact]
    public void ParseTestDecodingData_DeletePayment_ShouldReturnBefore()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.payments: DELETE: payment_id[bigint]:123 contract_id[bigint]:456 amount[numeric]:'100.50'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("prime", result!.Product);
        Assert.Equal("payments", result.Entity);
        Assert.Equal("DELETE", result.Op);
        Assert.NotNull(result.Before);
        Assert.Equal("123", result.Before!["payment_id"].ToString());
        Assert.Equal("456", result.Before!["contract_id"].ToString());
        Assert.Null(result.After);
    }

    [Fact]
    public void ParseTestDecodingData_UpdatePayment_ShouldReturnBeforeAndAfter()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.payments: UPDATE: old-key: payment_id[bigint]:123 amount[numeric]:'100.50' new-tuple: payment_id[bigint]:123 amount[numeric]:'200.00'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("UPDATE", result!.Op);
        Assert.NotNull(result.Before);
        Assert.Equal("123", result.Before!["payment_id"].ToString());
        Assert.Equal("100.50", result.Before!["amount"]);
        Assert.NotNull(result.After);
        Assert.Equal("123", result.After!["payment_id"].ToString());
        Assert.Equal("200.00", result.After!["amount"]);
    }

    [Fact]
    public void ParseTestDecodingData_BeginMarker_ShouldReturnNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { "BEGIN:1715012345678:1" });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ParseTestDecodingData_CommitMarker_ShouldReturnNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { "COMMIT:1715012345678" });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ParseTestDecodingData_WrongSchema_ShouldReturnNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { "table flex.contracts: INSERT: contract_id[bigint]:1" });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ParseTestDecodingData_UnmappedTable_ShouldReturnNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { "table prime.unknown_table: INSERT: id[bigint]:1" });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ParseTestDecodingData_InvalidFormat_ShouldReturnNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { "invalid format" });

        // Assert
        Assert.Null(result);
    }

    [Fact]
    public void ParseTestDecodingData_ParticipantInsert_ShouldNotHaveAggregate()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.participants: INSERT: participant_id[bigint]:1 name[character varying]:'John Doe'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("participants", result!.Entity);
        Assert.Null(result.Aggregate); // participants не имеет aggregate
    }

    [Fact]
    public void ParseTestDecodingData_StringValuesWithQuotes_ShouldParseCorrectly()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.contracts: INSERT: contract_id[bigint]:1 product_code[character varying]:'Prime.Extended' description[character varying]:'Test description with spaces'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("Prime.Extended", result!.After!["product_code"]);
        Assert.Equal("Test description with spaces", result.After!["description"]);
    }

    [Fact]
    public void ParseTestDecodingData_NullValues_ShouldHandleNull()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.contracts: INSERT: contract_id[bigint]:1 closed_at[timestamp]:null";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Null(result!.After!["closed_at"]);
    }

    [Fact]
    public void ParseTestDecodingData_AccountInsert_ShouldHaveAggregate()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.accounts: INSERT: account_id[bigint]:1 contract_id[bigint]:999 balance[numeric]:'1000.00'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("accounts", result!.Entity);
        Assert.NotNull(result.Aggregate);
        Assert.Equal("contract", result.Aggregate.Type);
        Assert.Equal("999", result.Aggregate.Id.ToString());
    }

    [Fact]
    public void ParseTestDecodingData_UpdateWithBeforeAndAfter_ShouldHandle()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.contracts: UPDATE: old-key: contract_id[bigint]:1 status[character varying]:'pending' new-tuple: contract_id[bigint]:1 status[character varying]:'active'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        Assert.Equal("UPDATE", result!.Op);
        Assert.Equal("pending", result.Before!["status"]);
        Assert.Equal("active", result.After!["status"]);
    }

    [Fact]
    public void ParseTestDecodingData_NumericValues_ShouldParseAsString()
    {
        // Arrange
        var walReader = CreateWalReader();
        var method = typeof(WalReader).GetMethod("ParseTestDecodingData", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        
        var data = "table prime.payments: INSERT: payment_id[bigint]:1 amount[numeric]:'1234.56'";

        // Act
        var result = (CdcMessage?)method!.Invoke(walReader, new object[] { data });

        // Assert
        Assert.NotNull(result);
        // Значения парсятся как строки из test_decoding
        Assert.Equal("1", result!.Key["payment_id"].ToString());
        Assert.Equal("1234.56", result.After!["amount"]);
    }
}

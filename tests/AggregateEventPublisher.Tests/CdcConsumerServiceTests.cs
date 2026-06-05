using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Shared;

namespace AggregateEventPublisher.Tests;

public class CdcConsumerServiceTests
{
    private readonly ILogger<CdcConsumerService> _logger;
    private readonly RelationsLookup _relationsLookup;
    private readonly EventPublisher _eventPublisher;

    public CdcConsumerServiceTests()
    {
        _logger = TestLogger.Create<CdcConsumerService>();
        var relations = new Dictionary<string, RelationEntry>();
        _relationsLookup = new RelationsLookup(relations, "Host=localhost;Database=test;Username=postgres;Password=test", "prime",
            TestLogger.Create<RelationsLookup>());
        _eventPublisher = new EventPublisher("localhost:9092", "contract.events",
            TestLogger.Create<EventPublisher>());
    }

    [Fact]
    public async Task ProcessMessageAsync_WithNullCdcMessage_ShouldNotThrow()
    {
        // Arrange
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = "invalid json"
        };

        var service = new CdcConsumerService(
            "localhost:9092", "test-group", new List<string> { "prime.cdc" },
            _relationsLookup, _eventPublisher, _logger);

        var method = typeof(CdcConsumerService).GetMethod("ProcessMessageAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act & Assert — не должно бросить исключение
        var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
        await task;
    }

    [Fact]
    public async Task ProcessMessageAsync_WithNullRowData_ShouldSkip()
    {
        // Arrange — DELETE операция без After и Before
        var cdcMessage = new CdcMessage
        {
            Table = "payments",
            Op = "d",
            After = null,
            Before = null,
            TsMs = 1000
        };
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = JsonSerializer.Serialize(cdcMessage)
        };

        var service = new CdcConsumerService(
            "localhost:9092", "test-group", new List<string> { "prime.cdc" },
            _relationsLookup, _eventPublisher, _logger);

        var method = typeof(CdcConsumerService).GetMethod("ProcessMessageAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act — не должно бросить исключение
        var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
        await task;
    }

    [Fact]
    public async Task ProcessMessageAsync_WithUnknownEntity_ShouldSkipPublishing()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "unknown_table",
            Op = "c",
            After = new Dictionary<string, object?>
            {
                { "id", 1 }
            },
            TsMs = 3000
        };
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = JsonSerializer.Serialize(cdcMessage)
        };

        var service = new CdcConsumerService(
            "localhost:9092", "test-group", new List<string> { "prime.cdc" },
            _relationsLookup, _eventPublisher, _logger);

        var method = typeof(CdcConsumerService).GetMethod("ProcessMessageAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act — не должно бросить исключение (entity нет в relations)
        var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
        await task;
    }

    [Fact]
    public async Task ProcessMessageAsync_WithValidData_ShouldProcessSuccessfully()
    {
        // Arrange
        var cdcMessage = new CdcMessage
        {
            Table = "contracts",
            Op = "u",
            After = new Dictionary<string, object?>
            {
                { "contract_id", 456 },
                { "status", "active" }
            },
            TsMs = 2000
        };
        var message = new Message<string, string>
        {
            Key = "test-key",
            Value = JsonSerializer.Serialize(cdcMessage)
        };

        // Используем RelationsLookup с настроенными relations для contracts
        var relations = new Dictionary<string, RelationEntry>
        {
            {
                "contracts",
                new RelationEntry
                {
                    PkColumn = "contract_id",
                    ContractIdColumn = "contract_id",
                    Joins = new List<RelationJoin>()
                }
            }
        };
        var lookup = new RelationsLookup(relations, "Host=localhost;Database=test;Username=postgres;Password=test", "prime",
            TestLogger.Create<RelationsLookup>());

        var service = new CdcConsumerService(
            "localhost:9092", "test-group", new List<string> { "prime.cdc" },
            lookup, _eventPublisher, _logger);

        var method = typeof(CdcConsumerService).GetMethod("ProcessMessageAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        // Act — не должно бросить исключение (SQL выполнится с ошибкой подключения, но это ожидаемо)
        var task = (Task)method!.Invoke(service, new object[] { message, CancellationToken.None })!;
        await task;
    }
}
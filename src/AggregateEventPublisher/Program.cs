using AggregateEventPublisher;
using AggregateEventPublisher.Config;
using Microsoft.Extensions.Logging;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

try
{
    var builder = Host.CreateApplicationBuilder(args);

    // Load domain-specific settings from YAML (relations, aggregate)
    var yamlPath = Path.Combine(AppContext.BaseDirectory, "appsettings.yaml");
    if (!File.Exists(yamlPath))
    {
        Console.Error.WriteLine("Configuration file not found: {0}", yamlPath);
        return;
    }

    var yamlContent = File.ReadAllText(yamlPath);

    var deserializer = new DeserializerBuilder()
        .WithNamingConvention(UnderscoredNamingConvention.Instance)
        .Build();

    var yamlRoot = deserializer.Deserialize<Dictionary<string, object>>(yamlContent);

    var serializer = new SerializerBuilder()
        .Build();

    // Load aggregate settings from YAML
    var aggregateType = "contract";
    var aggregateIdColumn = "contract_id";
    if (yamlRoot.TryGetValue("aggregate", out var aggregateObj) && aggregateObj != null)
    {
        var aggregateYaml = serializer.Serialize(aggregateObj);
        var aggregateSettings = deserializer.Deserialize<AggregateSettings>(aggregateYaml);
        if (aggregateSettings != null)
        {
            aggregateType = aggregateSettings.Type;
            aggregateIdColumn = aggregateSettings.IdColumn;
        }
    }

    // Load relations from YAML
    if (!yamlRoot.TryGetValue("relations", out var relationsObj) || relationsObj == null)
    {
        Console.Error.WriteLine("relations section is missing in appsettings.yaml");
        return;
    }
    var relationsYaml = serializer.Serialize(relationsObj);
    var relationsDict = deserializer.Deserialize<Dictionary<string, RelationEntry>>(relationsYaml)
        ?? new Dictionary<string, RelationEntry>();

    // Load infrastructure settings from appsettings.json via IConfiguration
    var connectionString = builder.Configuration.GetSection("AggregateEventPublisher:ConnectionString").Value
        ?? throw new InvalidOperationException("AggregateEventPublisher:ConnectionString is missing in appsettings.json");

    var schema = builder.Configuration.GetSection("AggregateEventPublisher:Schema").Value ?? "public";

    var kafkaSettings = new KafkaSettings();
    builder.Configuration.GetSection("AggregateEventPublisher:Kafka").Bind(kafkaSettings);

    // Register services
    builder.Services.AddSingleton(kafkaSettings);

    builder.Services.AddSingleton<IRelationsLookup>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<RelationsLookup>>();
        return new RelationsLookup(relationsDict, connectionString, schema, logger);
    });

    builder.Services.AddSingleton<IEventPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var logger = sp.GetRequiredService<ILogger<EventPublisher>>();
        return new EventPublisher(
            settings.BootstrapServers,
            settings.OutputTopic,
            logger);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var relationsLookup = sp.GetRequiredService<IRelationsLookup>();
        var eventPublisher = sp.GetRequiredService<IEventPublisher>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            relationsLookup,
            eventPublisher,
            aggregateType,
            aggregateIdColumn,
            logger);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Console.Error.WriteLine("AggregateEventPublisher terminated unexpectedly: {0}", ex.Message);
}

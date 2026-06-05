using AggregateEventPublisher;
using AggregateEventPublisher.Config;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

try
{
    var builder = Host.CreateApplicationBuilder(args);

    // Load YAML settings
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

    // Extract settings
    if (!yamlRoot.TryGetValue("connection_string", out var connStrObj) || connStrObj == null)
    {
        Console.Error.WriteLine("connection_string is missing in appsettings.yaml");
        return;
    }
    var connectionString = connStrObj.ToString()!;

    var schema = yamlRoot.GetValueOrDefault("schema")?.ToString() ?? "public";

    var serializer = new SerializerBuilder()
        .Build();

    // Load Kafka settings
    if (!yamlRoot.TryGetValue("kafka", out var kafkaObj) || kafkaObj == null)
    {
        Console.Error.WriteLine("kafka section is missing in appsettings.yaml");
        return;
    }
    var kafkaYaml = serializer.Serialize(kafkaObj);
    var kafkaSettings = deserializer.Deserialize<KafkaSettings>(kafkaYaml)
        ?? throw new InvalidOperationException("Failed to deserialize Kafka settings");

    // Load relations
    if (!yamlRoot.TryGetValue("relations", out var relationsObj) || relationsObj == null)
    {
        Console.Error.WriteLine("relations section is missing in appsettings.yaml");
        return;
    }
    var relationsYaml = serializer.Serialize(relationsObj);
    var relationsDict = deserializer.Deserialize<Dictionary<string, RelationEntry>>(relationsYaml)
        ?? new Dictionary<string, RelationEntry>();

    // Register services
    builder.Services.AddSingleton(kafkaSettings);

    builder.Services.AddSingleton<RelationsLookup>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<RelationsLookup>>();
        return new RelationsLookup(relationsDict, connectionString, schema, logger);
    });

    builder.Services.AddSingleton<EventPublisher>(sp =>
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
        var relationsLookup = sp.GetRequiredService<RelationsLookup>();
        var eventPublisher = sp.GetRequiredService<EventPublisher>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            relationsLookup,
            eventPublisher,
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

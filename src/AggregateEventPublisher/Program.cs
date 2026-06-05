using AggregateEventPublisher;
using AggregateEventPublisher.Config;
using Serilog;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .MinimumLevel.Information()
    .CreateLogger();

try
{
    Log.Information("Starting AggregateEventPublisher...");

    var builder = Host.CreateApplicationBuilder(args);

    // Load YAML settings
    var yamlPath = Path.Combine(AppContext.BaseDirectory, "appsettings.yaml");
    if (!File.Exists(yamlPath))
    {
        Log.Fatal("Configuration file not found: {Path}", yamlPath);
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
        Log.Fatal("connection_string is missing in appsettings.yaml");
        return;
    }
    var connectionString = connStrObj.ToString()!;

    var schema = yamlRoot.GetValueOrDefault("schema")?.ToString() ?? "public";

    var serializer = new SerializerBuilder()
        .Build();

    // Load Kafka settings
    if (!yamlRoot.TryGetValue("kafka", out var kafkaObj) || kafkaObj == null)
    {
        Log.Fatal("kafka section is missing in appsettings.yaml");
        return;
    }
    var kafkaYaml = serializer.Serialize(kafkaObj);
    var kafkaSettings = deserializer.Deserialize<KafkaSettings>(kafkaYaml)
        ?? throw new InvalidOperationException("Failed to deserialize Kafka settings");

    // Load relations
    if (!yamlRoot.TryGetValue("relations", out var relationsObj) || relationsObj == null)
    {
        Log.Fatal("relations section is missing in appsettings.yaml");
        return;
    }
    var relationsYaml = serializer.Serialize(relationsObj);
    var relationsDict = deserializer.Deserialize<Dictionary<string, RelationEntry>>(relationsYaml)
        ?? new Dictionary<string, RelationEntry>();

    // Register services
    builder.Services.AddSingleton(kafkaSettings);
    builder.Services.AddSingleton(new RelationsLookup(relationsDict, connectionString, schema, Log.Logger));

    builder.Services.AddSingleton<EventPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        return new EventPublisher(
            settings.BootstrapServers,
            settings.OutputTopic,
            Log.Logger);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var relationsLookup = sp.GetRequiredService<RelationsLookup>();
        var eventPublisher = sp.GetRequiredService<EventPublisher>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            relationsLookup,
            eventPublisher,
            Log.Logger);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Log.Fatal(ex, "AggregateEventPublisher terminated unexpectedly");
}
finally
{
    await Log.CloseAndFlushAsync();
}

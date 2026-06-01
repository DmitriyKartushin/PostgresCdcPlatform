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
    var yamlContent = File.ReadAllText(yamlPath);

    var deserializer = new DeserializerBuilder()
        .WithNamingConvention(UnderscoredNamingConvention.Instance)
        .Build();

    var yamlRoot = deserializer.Deserialize<Dictionary<string, object>>(yamlContent);

    // Extract settings
    var connectionString = yamlRoot["connection_string"]?.ToString() ?? string.Empty;
    var schema = yamlRoot["schema"]?.ToString() ?? "public";

    var serializer = new SerializerBuilder()
        .Build();
    var kafkaYaml = serializer.Serialize(yamlRoot["kafka"]);
    var kafkaSettings = deserializer.Deserialize<KafkaSettings>(kafkaYaml);

    // Load relations
    var relationsYaml = serializer.Serialize(yamlRoot["relations"]);
    var relationsDict = deserializer.Deserialize<Dictionary<string, RelationEntry>>(relationsYaml);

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

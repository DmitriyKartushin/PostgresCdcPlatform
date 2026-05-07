using PrimeCdcRouter;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Relations;
using PrimeCdcRouter.WAL;
using Serilog;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .MinimumLevel.Information()
    .CreateLogger();

try
{
    Log.Information("Starting PrimeCdcRouter...");

    var builder = Host.CreateApplicationBuilder(args);

    // Load YAML settings
    var yamlPath = Path.Combine(AppContext.BaseDirectory, "appsettings.yaml");
    var yamlContent = File.ReadAllText(yamlPath);

    var deserializer = new DeserializerBuilder()
        .WithNamingConvention(UnderscoredNamingConvention.Instance)
        .Build();

    var yamlRoot = deserializer.Deserialize<Dictionary<string, object>>(yamlContent);

    // Extract settings
    var connectionStrings = deserializer.Deserialize<ConnectionStrings>(
        yamlRoot["connection_strings"].ToString()!);

    var kafkaSettings = deserializer.Deserialize<KafkaSettings>(
        yamlRoot["kafka"].ToString()!);

    var replicationSettings = deserializer.Deserialize<ReplicationSettings>(
        yamlRoot["replication"].ToString()!);

    var cdcSettings = new CdcSettings
    {
        ConnectionStrings = connectionStrings,
        Kafka = kafkaSettings,
        Replication = replicationSettings
    };

    // Load YAML mapping
    var mappingPath = Path.Combine(AppContext.BaseDirectory, "Mapping", "prime.mapping.yaml");
    var mappingContent = File.ReadAllText(mappingPath);
    var mappingRoot = deserializer.Deserialize<Dictionary<string, Dictionary<string, Dictionary<string, TableMapping>>>>(mappingContent);
    var tableMappings = mappingRoot["mapping"]["prime"].Values.ToList();

    Log.Information("Loaded {Count} table mappings", tableMappings.Count);

    // Load relations
    var relationsPath = Path.Combine(AppContext.BaseDirectory, "Relations", "prime.relations.yaml");
    var relationsContent = File.ReadAllText(relationsPath);
    var relationsRoot = deserializer.Deserialize<Dictionary<string, Dictionary<string, List<RelationEntry>>>>(relationsContent);
    var relations = relationsRoot["relations"];

    Log.Information("Loaded {Count} relation entries", relations.Count);

    // Register services
    builder.Services.AddSingleton(cdcSettings);
    builder.Services.AddSingleton(tableMappings);
    builder.Services.AddSingleton(relations);

    builder.Services.AddSingleton<KafkaPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        return new KafkaPublisher(
            settings.Kafka.BootstrapServers,
            settings.Kafka.Topic,
            Log.Logger);
    });

    builder.Services.AddSingleton<WalReader>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var mappings = sp.GetRequiredService<List<TableMapping>>();
        var rels = sp.GetRequiredService<Dictionary<string, List<RelationEntry>>>();
        var publisher = sp.GetRequiredService<KafkaPublisher>();
        return new WalReader(
            settings.ConnectionStrings.Postgres,
            settings.Replication,
            mappings,
            rels,
            publisher,
            Log.Logger);
    });

    builder.Services.AddHostedService<CdcRouterHostedService>();

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Log.Fatal(ex, "PrimeCdcRouter terminated unexpectedly");
}
finally
{
    await Log.CloseAndFlushAsync();
}

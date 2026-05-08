using PrimeCdcRouter;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.WAL;
using Serilog;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .MinimumLevel.Information()
    .CreateLogger();

try
{
    Log.Information("Starting PrimeCdcRouter...");

    var builder = Host.CreateApplicationBuilder(args);

    // Bind configuration to CdcSettings using standard .NET configuration system
    var cdcSettings = new CdcSettings();
    builder.Configuration.Bind(cdcSettings);

    // Load YAML mapping
    var mappingPath = Path.Combine(AppContext.BaseDirectory, "Mapping", "prime.mapping.yaml");
    var mappingContent = File.ReadAllText(mappingPath);
    
    var deserializer = new YamlDotNet.Serialization.DeserializerBuilder()
        .WithNamingConvention(YamlDotNet.Serialization.NamingConventions.UnderscoredNamingConvention.Instance)
        .Build();
    var mappingRoot = deserializer.Deserialize<System.Collections.Generic.Dictionary<string, System.Collections.Generic.Dictionary<string, System.Collections.Generic.Dictionary<string, TableMapping>>>>(mappingContent);
    var tableMappings = mappingRoot["mapping"]["prime"].Values.ToList();

    Log.Information("Loaded {Count} table mappings", tableMappings.Count);

    // Register services
    builder.Services.AddSingleton(cdcSettings);
    builder.Services.AddSingleton(tableMappings);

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
        var publisher = sp.GetRequiredService<KafkaPublisher>();
        return new WalReader(
            settings.ConnectionStrings.Postgres,
            settings.Replication,
            mappings,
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

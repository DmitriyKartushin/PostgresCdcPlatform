using KafkaDbSinkRouter;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Repositories;
using KafkaDbSinkRouter.Writers;
using Serilog;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .MinimumLevel.Information()
    .CreateLogger();

try
{
    Log.Information("Starting KafkaDbSinkRouter...");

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
    var kafkaSettings = deserializer.Deserialize<KafkaSettings>(
        yamlRoot["kafka"].ToString()!);

    // Register services
    builder.Services.AddSingleton(kafkaSettings);
    builder.Services.AddSingleton<IIntegrationRepository, IntegrationRepository>(sp =>
    {
        return new IntegrationRepository(connectionString, Log.Logger);
    });

    builder.Services.AddSingleton<IntegrationWriter>(sp =>
    {
        var repository = sp.GetRequiredService<IIntegrationRepository>();
        return new IntegrationWriter(repository, Log.Logger);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var integrationWriter = sp.GetRequiredService<IntegrationWriter>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            integrationWriter,
            Log.Logger);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Log.Fatal(ex, "KafkaDbSinkRouter terminated unexpectedly");
}
finally
{
    await Log.CloseAndFlushAsync();
}

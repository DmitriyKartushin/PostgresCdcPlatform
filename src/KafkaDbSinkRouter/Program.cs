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

    var appSettings = new AppSettings();
    builder.Configuration.Bind(appSettings);

    builder.Services.AddSingleton(appSettings);

    
    // Register services
    builder.Services.AddSingleton(appSettings.Kafka);
    builder.Services.AddSingleton<IIntegrationRepository, IntegrationRepository>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<IntegrationRepository>>();
        return new IntegrationRepository(appSettings.ConnectionString, logger);
    });

    builder.Services.AddSingleton<IntegrationWriter>(sp =>
    {
        var repository = sp.GetRequiredService<IIntegrationRepository>();
        var logger = sp.GetRequiredService<ILogger<IntegrationWriter>>();
        return new IntegrationWriter(repository, logger);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var integrationWriter = sp.GetRequiredService<IntegrationWriter>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            integrationWriter,
            logger);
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

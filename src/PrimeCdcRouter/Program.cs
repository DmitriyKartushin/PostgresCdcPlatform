using PrimeCdcRouter;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using Serilog;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .MinimumLevel.Information()
    .CreateLogger();
 
try
{
    Log.Information("Starting PrimeCdcRouter...");

    var builder = Host.CreateApplicationBuilder(args);

    // 1. Загружаем CdcSettings из appsettings.json
    var cdcSettings = new CdcSettings();
    builder.Configuration.Bind(cdcSettings);

    // 2. Регистрируем настройки
    builder.Services.AddSingleton(cdcSettings);

    // 3. KafkaPublisher (без topic)
    builder.Services.AddSingleton<KafkaPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        return new KafkaPublisher(
            settings.Kafka.BootstrapServers,
            Log.Logger);
    });

    // 4. MappingResolver (через MappingLoader)
    builder.Services.AddSingleton<MappingResolver>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var logger = sp.GetRequiredService<ILogger<MappingResolver>>();

        var loader = new MappingLoader(settings.MappingFilePath);
        var root = loader.Load();

        return new MappingResolver(root.Mapping, logger);
    });

    // 5. WalReader
    builder.Services.AddSingleton<WalReader>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var publisher = sp.GetRequiredService<KafkaPublisher>();
        var resolver = sp.GetRequiredService<MappingResolver>();
        var logger = sp.GetRequiredService<ILogger<WalReader>>();

        return new WalReader(
            settings.ConnectionStrings.Postgres,
            settings.Replication,
            publisher,
            logger,
            resolver);
    });
    ;

    // 6. Hosted service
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
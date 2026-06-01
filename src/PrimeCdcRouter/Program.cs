using PrimeCdcRouter;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.WAL;

try
{
    var builder = Host.CreateApplicationBuilder(args);

    var cdcSettings = new CdcSettings();
    builder.Configuration.Bind(cdcSettings);

    builder.Services.AddSingleton(cdcSettings);

    builder.Services.AddSingleton<KafkaPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var logger = sp.GetRequiredService<ILogger<KafkaPublisher>>();

        return new KafkaPublisher(settings.Kafka.BootstrapServers, logger);
    });

    builder.Services.AddSingleton<MappingResolver>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var logger = sp.GetRequiredService<ILogger<MappingResolver>>();

        var loader = new MappingLoader(settings.MappingFilePath);
        var root = loader.Load();

        return new MappingResolver(root.Mapping, logger);
    });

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

    builder.Services.AddHostedService<CdcRouterHostedService>();

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Console.WriteLine($"Fatal error: {ex}");
}

using System.Text.Encodings.Web;
using System.Text.Json;
using PrimeCdcRouter;
using PrimeCdcRouter.Config;
using PrimeCdcRouter.Kafka;
using PrimeCdcRouter.Mapping;
using PrimeCdcRouter.WAL;
using Shared.Observability;

try
{
    var builder = Host.CreateApplicationBuilder(args);

    // Структурированные логи в JSON: поля сообщения (State) и области видимости
    // становятся отдельными JSON-полями, которые Alloy извлекает в Loki structured metadata.
    builder.Logging.AddJsonConsole(options =>
    {
        options.IncludeScopes = true;
        options.UseUtcTimestamp = true;
        options.TimestampFormat = "yyyy-MM-ddTHH:mm:ss.fffZ";
        options.JsonWriterOptions = new JsonWriterOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
        };
    });

    var cdcSettings = new CdcSettings();
    builder.Configuration.Bind(cdcSettings);

    var validationError = ValidateSettings(cdcSettings);
    if (validationError != null)
    {
        Console.Error.WriteLine($"Invalid configuration: {validationError}");
        Environment.ExitCode = 1;
        return;
    }

    var mappingPath = Path.IsPathRooted(cdcSettings.MappingFilePath)
        ? cdcSettings.MappingFilePath
        : Path.Combine(AppContext.BaseDirectory, cdcSettings.MappingFilePath);
    if (!File.Exists(mappingPath))
    {
        Console.Error.WriteLine($"Mapping file not found: {mappingPath}");
        Environment.ExitCode = 1;
        return;
    }

    builder.Services.AddSingleton(cdcSettings);
    builder.Services.AddSingleton(new CdcMetrics("prime-cdc-router"));

    builder.Services.AddSingleton<KafkaPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var logger = sp.GetRequiredService<ILogger<KafkaPublisher>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();

        return new KafkaPublisher(settings.Kafka.BootstrapServers, logger, metrics);
    });

    builder.Services.AddSingleton<MappingResolver>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var logger = sp.GetRequiredService<ILogger<MappingResolver>>();

        var loader = new MappingLoader(mappingPath);
        var root = loader.Load();

        return new MappingResolver(root.Mapping, logger);
    });

    builder.Services.AddSingleton<WalReader>(sp =>
    {
        var settings = sp.GetRequiredService<CdcSettings>();
        var publisher = sp.GetRequiredService<KafkaPublisher>();
        var resolver = sp.GetRequiredService<MappingResolver>();
        var logger = sp.GetRequiredService<ILogger<WalReader>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();

        return new WalReader(
            settings.ConnectionStrings.Postgres,
            settings.Replication,
            publisher,
            logger,
            resolver,
            metrics);
    });

    builder.Services.AddHostedService<CdcRouterHostedService>();

    var host = builder.Build();

    var startupLogger = host.Services.GetRequiredService<ILoggerFactory>()
        .CreateLogger("PrimeCdcRouter.Startup");

    var metricsPort = MetricsServerHost.ResolvePort(
        builder.Configuration[MetricsServerHost.PortConfigurationKey],
        startupLogger);
    var metricsServer = MetricsServerHost.Start(metricsPort, startupLogger);

    try
    {
        await host.RunAsync();
    }
    finally
    {
        metricsServer?.Dispose();
    }
}
catch (Exception ex)
{
    Console.Error.WriteLine($"Fatal error: {ex}");
    Environment.ExitCode = 1;
}

static string? ValidateSettings(CdcSettings settings)
{
    if (string.IsNullOrWhiteSpace(settings.ConnectionStrings.Postgres))
        return "ConnectionStrings:Postgres must not be empty";

    if (string.IsNullOrWhiteSpace(settings.Kafka.BootstrapServers))
        return "Kafka:BootstrapServers must not be empty";

    if (string.IsNullOrWhiteSpace(settings.Replication.SlotName))
        return "Replication:SlotName must not be empty";

    if (string.IsNullOrWhiteSpace(settings.Replication.PublicationName))
        return "Replication:PublicationName must not be empty";

    if (!string.Equals(settings.Replication.Plugin, "pgoutput", StringComparison.OrdinalIgnoreCase))
        return $"Replication:Plugin must be 'pgoutput' (actual: '{settings.Replication.Plugin}')";

    if (string.IsNullOrWhiteSpace(settings.MappingFilePath))
        return "MappingFilePath must not be empty";

    return null;
}

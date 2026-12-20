using System.Text.Encodings.Web;
using System.Text.Json;
using KafkaDbSinkRouter;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Repositories;
using KafkaDbSinkRouter.Writers;
using Shared;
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

    var appSettings = new AppSettings();
    builder.Configuration.Bind(appSettings);

    var validationError = ValidateSettings(appSettings);
    if (validationError != null)
    {
        Console.Error.WriteLine($"Invalid configuration: {validationError}");
        Environment.ExitCode = 1;
        return;
    }

    var usePostgres = string.Equals(
        appSettings.Provider.Trim(),
        "Postgres",
        StringComparison.OrdinalIgnoreCase);

    builder.Services.AddSingleton(appSettings);

    // Register services
    builder.Services.AddSingleton(appSettings.Kafka);
    builder.Services.AddSingleton(new CdcMetrics("kafka-db-sink-router"));

    // Выбор провайдера целевой БД: MSSQL (по умолчанию) или PostgreSQL.
    if (usePostgres)
    {
        builder.Services.AddSingleton<IIntegrationRepository>(sp =>
        {
            var logger = sp.GetRequiredService<ILogger<PostgresIntegrationRepository>>();
            return new PostgresIntegrationRepository(appSettings.ConnectionString, logger);
        });
    }
    else
    {
        builder.Services.AddSingleton<IIntegrationRepository>(sp =>
        {
            var logger = sp.GetRequiredService<ILogger<IntegrationRepository>>();
            return new IntegrationRepository(appSettings.ConnectionString, logger);
        });
    }

    builder.Services.AddSingleton<IDeadLetterPublisher>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<KafkaDeadLetterPublisher>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new KafkaDeadLetterPublisher(
            appSettings.Kafka.BootstrapServers,
            appSettings.Kafka.DlqTopic,
            logger,
            metrics);
    });

    builder.Services.AddSingleton<IntegrationWriter>(sp =>
    {
        var repository = sp.GetRequiredService<IIntegrationRepository>();
        var logger = sp.GetRequiredService<ILogger<IntegrationWriter>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new IntegrationWriter(repository, logger, metrics);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var integrationWriter = sp.GetRequiredService<IntegrationWriter>();
        var deadLetterPublisher = sp.GetRequiredService<IDeadLetterPublisher>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            integrationWriter,
            deadLetterPublisher,
            logger,
            metrics);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();

    var startupLogger = host.Services.GetRequiredService<ILoggerFactory>()
        .CreateLogger("KafkaDbSinkRouter.Startup");

    startupLogger.LogInformation("Target database provider: {Provider}", appSettings.Provider.Trim());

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
    Console.Error.WriteLine($"KafkaDbSinkRouter terminated unexpectedly: {ex}");
    Environment.ExitCode = 1;
}

static string? ValidateSettings(AppSettings settings)
{
    if (string.IsNullOrWhiteSpace(settings.Provider)
        || (!string.Equals(settings.Provider.Trim(), "Mssql", StringComparison.OrdinalIgnoreCase)
            && !string.Equals(settings.Provider.Trim(), "Postgres", StringComparison.OrdinalIgnoreCase)))
    {
        return $"Provider must be 'Mssql' or 'Postgres' (actual: '{settings.Provider}')";
    }

    if (string.IsNullOrWhiteSpace(settings.ConnectionString))
        return "ConnectionString must not be empty";

    if (string.IsNullOrWhiteSpace(settings.Kafka.BootstrapServers))
        return "Kafka:BootstrapServers must not be empty";

    if (string.IsNullOrWhiteSpace(settings.Kafka.GroupId))
        return "Kafka:GroupId must not be empty";

    if (settings.Kafka.Topics == null || settings.Kafka.Topics.Count == 0 || settings.Kafka.Topics.Any(string.IsNullOrWhiteSpace))
        return "Kafka:Topics must contain at least one topic";

    if (string.IsNullOrWhiteSpace(settings.Kafka.DlqTopic))
        return "Kafka:DlqTopic must not be empty";

    return null;
}

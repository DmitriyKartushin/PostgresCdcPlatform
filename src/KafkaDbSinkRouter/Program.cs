using KafkaDbSinkRouter;
using KafkaDbSinkRouter.Config;
using KafkaDbSinkRouter.Repositories;
using KafkaDbSinkRouter.Writers;
using Shared;

try
{
    var builder = Host.CreateApplicationBuilder(args);

    var appSettings = new AppSettings();
    builder.Configuration.Bind(appSettings);

    var validationError = ValidateSettings(appSettings);
    if (validationError != null)
    {
        Console.Error.WriteLine($"Invalid configuration: {validationError}");
        Environment.ExitCode = 1;
        return;
    }

    builder.Services.AddSingleton(appSettings);

    // Register services
    builder.Services.AddSingleton(appSettings.Kafka);

    builder.Services.AddSingleton<IIntegrationRepository>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<IntegrationRepository>>();
        return new IntegrationRepository(appSettings.ConnectionString, logger);
    });

    builder.Services.AddSingleton<IDeduplicationStore>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<DeduplicationStore>>();
        return new DeduplicationStore(appSettings.ConnectionString, logger);
    });

    builder.Services.AddSingleton<IDeadLetterPublisher>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<KafkaDeadLetterPublisher>>();
        return new KafkaDeadLetterPublisher(
            appSettings.Kafka.BootstrapServers,
            appSettings.Kafka.DlqTopic,
            logger);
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
        var deduplicationStore = sp.GetRequiredService<IDeduplicationStore>();
        var deadLetterPublisher = sp.GetRequiredService<IDeadLetterPublisher>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            integrationWriter,
            deduplicationStore,
            deadLetterPublisher,
            logger);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();
    await host.RunAsync();
}
catch (Exception ex)
{
    Console.Error.WriteLine($"KafkaDbSinkRouter terminated unexpectedly: {ex}");
    Environment.ExitCode = 1;
}

static string? ValidateSettings(AppSettings settings)
{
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

using System.Text.Encodings.Web;
using System.Text.Json;
using AggregateEventPublisher;
using AggregateEventPublisher.Config;
using Shared;
using Shared.Observability;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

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

    // Load domain-specific settings from YAML (relations, aggregate)
    var yamlPath = Path.Combine(AppContext.BaseDirectory, "appsettings.yaml");
    if (!File.Exists(yamlPath))
    {
        Console.Error.WriteLine("Configuration file not found: {0}", yamlPath);
        Environment.ExitCode = 1;
        return;
    }

    var yamlContent = File.ReadAllText(yamlPath);

    var deserializer = new DeserializerBuilder()
        .WithNamingConvention(UnderscoredNamingConvention.Instance)
        .Build();

    var yamlRoot = deserializer.Deserialize<Dictionary<string, object>>(yamlContent)
                   ?? new Dictionary<string, object>();

    var serializer = new SerializerBuilder()
        .Build();

    // Load aggregate settings from YAML
    var aggregateSettings = new AggregateSettings();
    if (yamlRoot.TryGetValue("aggregate", out var aggregateObj) && aggregateObj != null)
    {
        var aggregateYaml = serializer.Serialize(aggregateObj);
        aggregateSettings = deserializer.Deserialize<AggregateSettings>(aggregateYaml) ?? new AggregateSettings();
    }

    if (string.IsNullOrWhiteSpace(aggregateSettings.Type) || string.IsNullOrWhiteSpace(aggregateSettings.IdColumn))
    {
        Console.Error.WriteLine("aggregate.type and aggregate.id_column must not be empty in appsettings.yaml");
        Environment.ExitCode = 1;
        return;
    }

    // Load relations from YAML
    if (!yamlRoot.TryGetValue("relations", out var relationsObj) || relationsObj == null)
    {
        Console.Error.WriteLine("relations section is missing in appsettings.yaml");
        Environment.ExitCode = 1;
        return;
    }
    var relationsYaml = serializer.Serialize(relationsObj);
    var relationsDict = deserializer.Deserialize<Dictionary<string, RelationEntry>>(relationsYaml)
        ?? new Dictionary<string, RelationEntry>();

    var relationsError = ValidateRelations(relationsDict);
    if (relationsError != null)
    {
        Console.Error.WriteLine("Invalid relations configuration: {0}", relationsError);
        Environment.ExitCode = 1;
        return;
    }

    // Load infrastructure settings from appsettings.json via IConfiguration
    var connectionString = builder.Configuration.GetSection("AggregateEventPublisher:ConnectionString").Value;
    if (string.IsNullOrWhiteSpace(connectionString))
    {
        Console.Error.WriteLine("AggregateEventPublisher:ConnectionString is missing in appsettings.json");
        Environment.ExitCode = 1;
        return;
    }

    var schema = builder.Configuration.GetSection("AggregateEventPublisher:Schema").Value ?? "public";

    var kafkaSettings = new KafkaSettings();
    builder.Configuration.GetSection("AggregateEventPublisher:Kafka").Bind(kafkaSettings);

    var kafkaError = ValidateKafkaSettings(kafkaSettings);
    if (kafkaError != null)
    {
        Console.Error.WriteLine("Invalid Kafka configuration: {0}", kafkaError);
        Environment.ExitCode = 1;
        return;
    }

    // Register services
    builder.Services.AddSingleton(kafkaSettings);
    builder.Services.AddSingleton(new CdcMetrics("aggregate-event-publisher"));

    builder.Services.AddSingleton<IRelationsLookup>(sp =>
    {
        var logger = sp.GetRequiredService<ILogger<RelationsLookup>>();
        return new RelationsLookup(relationsDict, connectionString, schema, logger);
    });

    builder.Services.AddSingleton<IEventPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var logger = sp.GetRequiredService<ILogger<EventPublisher>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new EventPublisher(
            settings.BootstrapServers,
            settings.OutputTopic,
            logger,
            metrics);
    });

    builder.Services.AddSingleton<IDeadLetterPublisher>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var logger = sp.GetRequiredService<ILogger<KafkaDeadLetterPublisher>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new KafkaDeadLetterPublisher(
            settings.BootstrapServers,
            settings.DlqTopic,
            logger,
            metrics);
    });

    builder.Services.AddSingleton<CdcConsumerService>(sp =>
    {
        var settings = sp.GetRequiredService<KafkaSettings>();
        var relationsLookup = sp.GetRequiredService<IRelationsLookup>();
        var eventPublisher = sp.GetRequiredService<IEventPublisher>();
        var deadLetterPublisher = sp.GetRequiredService<IDeadLetterPublisher>();
        var logger = sp.GetRequiredService<ILogger<CdcConsumerService>>();
        var metrics = sp.GetRequiredService<CdcMetrics>();
        return new CdcConsumerService(
            settings.BootstrapServers,
            settings.GroupId,
            settings.Topics,
            relationsLookup,
            eventPublisher,
            deadLetterPublisher,
            aggregateSettings.Type,
            aggregateSettings.IdColumn,
            logger,
            metrics,
            settings.BatchSize,
            settings.BatchTimeoutMs);
    });

    builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcConsumerService>());

    var host = builder.Build();

    var startupLogger = host.Services.GetRequiredService<ILoggerFactory>()
        .CreateLogger("AggregateEventPublisher.Startup");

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
    Console.Error.WriteLine("AggregateEventPublisher terminated unexpectedly: {0}", ex);
    Environment.ExitCode = 1;
}

static string? ValidateKafkaSettings(KafkaSettings settings)
{
    if (string.IsNullOrWhiteSpace(settings.BootstrapServers))
        return "AggregateEventPublisher:Kafka:BootstrapServers must not be empty";

    if (string.IsNullOrWhiteSpace(settings.GroupId))
        return "AggregateEventPublisher:Kafka:GroupId must not be empty";

    if (settings.Topics == null || settings.Topics.Count == 0 || settings.Topics.Any(string.IsNullOrWhiteSpace))
        return "AggregateEventPublisher:Kafka:Topics must contain at least one topic";

    if (string.IsNullOrWhiteSpace(settings.OutputTopic))
        return "AggregateEventPublisher:Kafka:OutputTopic must not be empty";

    if (string.IsNullOrWhiteSpace(settings.DlqTopic))
        return "AggregateEventPublisher:Kafka:DlqTopic must not be empty";

    if (settings.BatchSize < 0 || settings.BatchSize > 10000)
        return "AggregateEventPublisher:Kafka:BatchSize must be between 0 and 10000 (0 or 1 disables batching)";

    if (settings.BatchTimeoutMs < 0)
        return "AggregateEventPublisher:Kafka:BatchTimeoutMs must not be negative";

    return null;
}

static string? ValidateRelations(Dictionary<string, RelationEntry> relations)
{
    if (relations.Count == 0)
        return "relations section must contain at least one entity";

    foreach (var (entity, entry) in relations)
    {
        if (string.IsNullOrWhiteSpace(entry.TargetColumn))
            return $"relations.{entity}.contract_id_column must not be empty";
        if (string.IsNullOrWhiteSpace(entry.PkColumn))
            return $"relations.{entity}.pk_column must not be empty";

        foreach (var join in entry.Joins)
        {
            if (string.IsNullOrWhiteSpace(join.Table))
                return $"relations.{entity}.joins[].table must not be empty";
            if (string.IsNullOrWhiteSpace(join.On))
                return $"relations.{entity}.joins[].on must not be empty";
        }
    }

    return null;
}

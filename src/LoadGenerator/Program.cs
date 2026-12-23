using System.Text.Encodings.Web;
using System.Text.Json;
using LoadGenerator;
using LoadGenerator.Config;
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

    var loadSettings = new LoadSettings();
    builder.Configuration.GetSection("LoadGenerator").Bind(loadSettings);
    loadSettings.ProductCode = loadSettings.ProductCode?.Trim() ?? string.Empty;

    var validationError = LoadSettingsValidator.Validate(loadSettings);
    if (validationError != null)
    {
        Console.Error.WriteLine($"Invalid configuration: {validationError}");
        Environment.ExitCode = 1;
        return;
    }

    builder.Services.AddSingleton(loadSettings);
    builder.Services.AddSingleton(new LoadGeneratorMetrics("load-generator"));
    builder.Services.AddSingleton<ILoadDataSource>(
        _ => new PostgresLoadDataSource(loadSettings.ConnectionString));
    builder.Services.AddSingleton<LoadGeneratorService>();
    builder.Services.AddHostedService(sp => sp.GetRequiredService<LoadGeneratorService>());

    var host = builder.Build();

    var startupLogger = host.Services.GetRequiredService<ILoggerFactory>()
        .CreateLogger("LoadGenerator.Startup");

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
    Console.Error.WriteLine($"LoadGenerator terminated unexpectedly: {ex}");
    Environment.ExitCode = 1;
}

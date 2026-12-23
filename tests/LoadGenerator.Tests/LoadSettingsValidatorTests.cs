using LoadGenerator.Config;

namespace LoadGenerator.Tests;

/// <summary>
/// Тесты валидации настроек генератора нагрузки (<see cref="LoadSettingsValidator"/>).
/// </summary>
public class LoadSettingsValidatorTests
{
    private static LoadSettings ValidSettings() => new()
    {
        ConnectionString = "Host=prime-db;Port=5432;Database=prime_db;Username=prime_user;Password=prime_pass",
        ProductCode = "LOAD",
        RowsPerPhase = 10,
        Cycles = 1,
        PauseBetweenPhasesMs = 0,
        PauseBetweenCyclesMs = 0
    };

    [Fact]
    public void Validate_WithValidSettings_ReturnsNull()
    {
        Assert.Null(LoadSettingsValidator.Validate(ValidSettings()));
    }

    [Fact]
    public void Validate_WithNullSettings_ReturnsError()
    {
        Assert.NotNull(LoadSettingsValidator.Validate(null));
    }

    [Fact]
    public void Validate_WithEmptyConnectionString_ReturnsError()
    {
        var settings = ValidSettings();
        settings.ConnectionString = "   ";

        Assert.NotNull(LoadSettingsValidator.Validate(settings));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("1234567890123456789012345678901")]
    public void Validate_WithInvalidProductCode_ReturnsError(string productCode)
    {
        var settings = ValidSettings();
        settings.ProductCode = productCode;

        Assert.NotNull(LoadSettingsValidator.Validate(settings));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(LoadSettingsValidator.MaxRowsPerPhase + 1)]
    public void Validate_WithInvalidRowsPerPhase_ReturnsError(int rows)
    {
        var settings = ValidSettings();
        settings.RowsPerPhase = rows;

        Assert.NotNull(LoadSettingsValidator.Validate(settings));
    }

    [Fact]
    public void Validate_WithNegativeCycles_ReturnsError()
    {
        var settings = ValidSettings();
        settings.Cycles = -1;

        Assert.NotNull(LoadSettingsValidator.Validate(settings));
    }

    [Fact]
    public void Validate_WithZeroCycles_MeansInfiniteAndIsValid()
    {
        var settings = ValidSettings();
        settings.Cycles = 0;

        Assert.Null(LoadSettingsValidator.Validate(settings));
    }

    [Theory]
    [InlineData(-1, 0)]
    [InlineData(0, -1)]
    public void Validate_WithNegativePause_ReturnsError(int pausePhases, int pauseCycles)
    {
        var settings = ValidSettings();
        settings.PauseBetweenPhasesMs = pausePhases;
        settings.PauseBetweenCyclesMs = pauseCycles;

        Assert.NotNull(LoadSettingsValidator.Validate(settings));
    }
}

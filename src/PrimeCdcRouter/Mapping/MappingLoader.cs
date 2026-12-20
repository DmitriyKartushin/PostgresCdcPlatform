using PrimeCdcRouter.Config;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

namespace PrimeCdcRouter.Mapping;

/// <summary>
/// Загружает YAML-файл маппинга таблиц в <see cref="MappingRoot"/>.
/// </summary>
public class MappingLoader
{
    private readonly string _filePath;

    /// <summary>
    /// Создаёт загрузчик маппинга.
    /// </summary>
    /// <param name="filePath">Абсолютный путь к YAML-файлу маппинга.</param>
    public MappingLoader(string filePath)
    {
        _filePath = filePath;
    }

    /// <summary>
    /// Читает и десериализует YAML-файл маппинга.
    /// </summary>
    /// <exception cref="FileNotFoundException">Файл маппинга не найден.</exception>
    /// <exception cref="InvalidOperationException">Файл не содержит корректного маппинга.</exception>
    public MappingRoot Load()
    {
        if (!File.Exists(_filePath))
            throw new FileNotFoundException($"Mapping file not found: {_filePath}", _filePath);

        var yaml = File.ReadAllText(_filePath);

        var deserializer = new DeserializerBuilder()
            .WithNamingConvention(CamelCaseNamingConvention.Instance)
            .Build();

        return deserializer.Deserialize<MappingRoot>(yaml)
               ?? throw new InvalidOperationException($"Mapping file is empty or invalid: {_filePath}");
    }
}

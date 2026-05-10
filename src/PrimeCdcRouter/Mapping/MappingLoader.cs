using PrimeCdcRouter.Config;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

public class MappingLoader
{
    private readonly string _filePath;

    public MappingLoader(string filePath)
    {
        _filePath = filePath;
    }

    public MappingRoot Load()
    {
        var yaml = File.ReadAllText(_filePath);

        var deserializer = new DeserializerBuilder()
            .WithNamingConvention(CamelCaseNamingConvention.Instance)
            .Build();

        return deserializer.Deserialize<MappingRoot>(yaml);
    }
}
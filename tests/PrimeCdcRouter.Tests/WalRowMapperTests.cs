using PrimeCdcRouter.WAL;
using Shared;

namespace PrimeCdcRouter.Tests;

/// <summary>
/// Тесты для чистых функций маппинга кортежей pgoutput <see cref="WalRowMapper"/>.
/// </summary>
public class WalRowMapperTests
{
    private static readonly IReadOnlyList<RelationColumn> Columns = new List<RelationColumn>
    {
        new("contract_id", 20),
        new("status", 25),
        new("notes", 1043),
        new("balance", 1700),
        new("internal_note", 25)
    };

    private static List<WalColumnValue> Values(
        string id = "123",
        string status = "active",
        string? notes = "note",
        string balance = "100.50",
        string internalNote = "hidden",
        WalValueKind notesKind = WalValueKind.Value)
    {
        return new List<WalColumnValue>
        {
            new(WalValueKind.Value, id),
            new(WalValueKind.Value, status),
            new(notesKind, notes),
            new(WalValueKind.Value, balance),
            new(WalValueKind.Value, internalNote)
        };
    }

    [Fact]
    public void ResolveTypeName_KnownOid_ReturnsReadableName()
    {
        // Act & Assert
        Assert.Equal("bigint", WalRowMapper.ResolveTypeName(20));
        Assert.Equal("text", WalRowMapper.ResolveTypeName(25));
        Assert.Equal("numeric", WalRowMapper.ResolveTypeName(1700));
        Assert.Equal("jsonb", WalRowMapper.ResolveTypeName(3802));
    }

    [Fact]
    public void ResolveTypeName_UnknownOid_ReturnsFallback()
    {
        // Act
        var name = WalRowMapper.ResolveTypeName(999999);

        // Assert
        Assert.Equal("unknown-oid-999999", name);
    }

    [Fact]
    public void BuildRow_WithValues_MapsValuesAndTypes()
    {
        // Act
        var row = WalRowMapper.BuildRow(Columns, Values(), new[] { "internal_note" });

        // Assert
        Assert.Equal(4, row.Count);
        Assert.Equal("123", row["contract_id"].Value);
        Assert.Equal("bigint", row["contract_id"].Type);
        Assert.Equal("active", row["status"].Value);
        Assert.Equal("text", row["status"].Type);
        Assert.Equal("100.50", row["balance"].Value);
        Assert.Equal("numeric", row["balance"].Type);
        Assert.DoesNotContain("internal_note", row.Keys);
    }

    [Fact]
    public void BuildRow_WithNullValue_KeepsFieldWithNullValue()
    {
        // Arrange
        var values = Values();
        values[1] = new WalColumnValue(WalValueKind.Null, null);

        // Act
        var row = WalRowMapper.BuildRow(Columns, values, Array.Empty<string>());

        // Assert
        Assert.True(row.ContainsKey("status"));
        Assert.Null(row["status"].Value);
        Assert.Equal("text", row["status"].Type);
    }

    [Fact]
    public void BuildRow_WithUnchangedToast_SkipsColumn()
    {
        // Arrange
        var values = Values(notesKind: WalValueKind.UnchangedToast);

        // Act
        var row = WalRowMapper.BuildRow(Columns, values, Array.Empty<string>());

        // Assert
        Assert.DoesNotContain("notes", row.Keys);
        Assert.Contains("contract_id", row.Keys);
    }

    [Fact]
    public void BuildRow_WithColumnCountMismatch_ThrowsInvalidOperationException()
    {
        // Arrange
        var values = Values();
        values.RemoveAt(0);

        // Act & Assert
        Assert.Throws<InvalidOperationException>(() =>
            WalRowMapper.BuildRow(Columns, values, Array.Empty<string>()));
    }

    [Fact]
    public void BuildKey_WithKeyColumns_ReturnsOnlyKeyColumns()
    {
        // Act
        var key = WalRowMapper.BuildKey(Columns, Values(id: "42"), new[] { "contract_id" });

        // Assert
        Assert.Single(key);
        Assert.Equal("42", key["contract_id"].Value);
        Assert.Equal("bigint", key["contract_id"].Type);
    }

    [Fact]
    public void BuildKey_WithNullValue_SkipsColumn()
    {
        // Arrange
        var values = Values();
        values[0] = new WalColumnValue(WalValueKind.Null, null);

        // Act
        var key = WalRowMapper.BuildKey(Columns, values, new[] { "contract_id" });

        // Assert
        Assert.Empty(key);
    }

    [Fact]
    public void BuildKey_WithUnchangedToast_SkipsColumn()
    {
        // Arrange
        var values = Values(notesKind: WalValueKind.UnchangedToast);

        // Act
        var key = WalRowMapper.BuildKey(Columns, values, new[] { "contract_id", "notes" });

        // Assert
        Assert.Single(key);
        Assert.True(key.ContainsKey("contract_id"));
        Assert.False(key.ContainsKey("notes"));
    }

    [Fact]
    public void BuildKey_WithColumnCountMismatch_ThrowsInvalidOperationException()
    {
        // Arrange
        var values = Values();
        values.RemoveAt(0);

        // Act & Assert
        Assert.Throws<InvalidOperationException>(() =>
            WalRowMapper.BuildKey(Columns, values, new[] { "contract_id" }));
    }

    [Fact]
    public void BuildRow_ResolvedValues_CanBeUsedAsKey()
    {
        // Arrange
        var values = Values(id: "7");

        // Act
        var row = WalRowMapper.BuildRow(Columns, values, Array.Empty<string>());
        var key = WalRowMapper.BuildKey(Columns, values, new[] { "contract_id" });

        // Assert
        Assert.Equal(row["contract_id"].Value, key["contract_id"].Value);
        Assert.Equal(row["contract_id"].Type, key["contract_id"].Type);
        Assert.IsType<CdcField>(key["contract_id"]);
    }
}

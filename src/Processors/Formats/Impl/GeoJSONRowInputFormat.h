#pragma once

#include <optional>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Columns/ColumnVariant.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/IRowInputFormat.h>

namespace DB
{

class FormatFactory;
class PeekableReadBuffer;

/// Reads a GeoJSON Feature or FeatureCollection, yielding one row per feature.
/// The output schema is: id String, geometry Geometry, properties JSON.
class GeoJSONRowInputFormat final : public IRowInputFormat
{
public:
    GeoJSONRowInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        Params params_,
        const FormatSettings & format_settings_);

    String getName() const override { return "GeoJSONRowInputFormat"; }
    void resetParser() override;

protected:
    void readSuffix() override;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;
    bool readCollectionPrefix(PeekableReadBuffer & buf);
    void readCollectionSuffix(ReadBuffer & buf);
    bool readFeature(ReadBuffer & buf, MutableColumns & columns, RowReadExtension & ext);
    /// Read and validate a Feature's `geometry` member. When `col` is null the geometry is only
    /// validated (and nothing is inserted), so a `geometry` that is not a requested output column is
    /// still checked for structural validity instead of being skipped as generic JSON.
    void readGeometry(ReadBuffer & buf, IColumn * col);
    bool readTopLevelType(ReadBuffer & buf);

    const FormatSettings format_settings;
    bool first_row = true;
    bool done = false;
    bool single_feature = false;
    /// Whether the required top-level `type` member was seen and validated as `FeatureCollection`.
    bool top_level_type_validated = false;

    std::optional<size_t> id_col_idx;
    std::optional<size_t> geometry_col_idx;
    std::optional<size_t> properties_col_idx;

    UnorderedMapWithMemoryTracking<String, ColumnVariant::Discriminator> geometry_discriminators;
    /// Set if the type of the `geometry` column has the `GeometryCollection` alternative (the `Geometry` type has it).
    std::optional<ColumnVariant::Discriminator> geometry_collection_discriminator;
};

class GeoJSONExternalSchemaReader : public IExternalSchemaReader
{
public:
    NamesAndTypesList readSchema() override;
};

void registerInputFormatGeoJSON(FormatFactory & factory);
void registerGeoJSONSchemaReader(FormatFactory & factory);

}

#pragma once

#include "config.h"

#if USE_ARROW

#include <Processors/Formats/ISchemaReader.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>

namespace DB
{

class ReadBuffer;

/// Native schema reader for the `Arrow` and `ArrowStream` formats (no Apache Arrow library).
class ArrowIPCSchemaReader final : public ISchemaReader
{
public:
    ArrowIPCSchemaReader(ReadBuffer & in_, bool stream_, const FormatSettings & format_settings_);

    NamesAndTypesList readSchema() override;

    std::optional<size_t> readNumberOrRows() override;

    /// The parser reads only the requested columns and never touches the rest of the file,
    /// regardless of `input_format_skip_unknown_fields`.
    [[nodiscard]] bool alwaysSkipsUnknownFields() const override { return true; }

    /// The parser `castColumn`s a decoded numeric column to the requested destination type, and
    /// `CAST` into the `UInt32`-backed `IPv4` is implemented only from an unsigned integer, so only
    /// an unsigned integer source column is accepted into an `IPv4` column.
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override { return NumericValueIntoIPv4Column::UnsignedIntegerOnly; }

    [[nodiscard]] bool castsStringSourceColumns() const override { return true; }

    /// The data carries named columns that the parser maps onto the destination by name.
    [[nodiscard]] bool mapsColumnsByName() const override { return true; }

    [[nodiscard]] bool allowsMissingNamedColumns() const override { return format_settings.arrow.allow_missing_columns; }

    [[nodiscard]] bool usesCaseInsensitiveColumnMatching() const override { return format_settings.arrow.case_insensitive_column_matching; }

    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return true; }

private:
    const bool stream;
    const FormatSettings format_settings;
    /// Total number of rows of the Arrow file, summed from the record-batch footer blocks during
    /// `readSchema` (the file format only); `nullopt` for `ArrowStream`, which cannot be counted up front.
    std::optional<size_t> num_rows_in_file;
};

namespace ArrowIPC
{

/// The columns inferred from an Arrow schema, following `schema_inference_make_columns_nullable`,
/// `input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference` and the GeoParquet metadata.
NamesAndTypesList inferColumns(const ArrowSchema & schema, const FormatSettings & format_settings);

/// Removes `Nullable` at every depth, as `schema_inference_make_columns_nullable = 0` requires, except around
/// `Nothing`: the type of an Arrow `null` field holds only NULLs and stays `Nullable(Nothing)`.
DataTypePtr removeNullableForInference(const DataTypePtr & type, const FormatSettings & format_settings);

}

}

#endif

#pragma once

#include "config.h"
#include <list>

#if USE_ORC

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/BlockMissingValues.h>
#include <Formats/FormatSettings.h>
#include <Formats/FormatFilterInfo.h>
#include <IO/ReadBufferFromString.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <boost/algorithm/string.hpp>
#include <Processors/Formats/Impl/ORC/Reader.h>
#include <Common/threadPoolCallbackRunner.h>

namespace DB
{

class KeyCondition;

class ORCInputStream : public ORC::InputStream
{
public:
    ORCInputStream(SeekableReadBuffer & in_, size_t file_size_, bool use_prefetch);

    UInt64 getLength() const override;
    void read(void * buf, UInt64 length, UInt64 offset) override;
    std::future<void> readAsync(void * buf, UInt64 length, UInt64 offset) override;
    const std::string & getName() const override { return name; }

protected:
    SeekableReadBuffer & in;
    size_t file_size;
    /// Use offset-based reads (ReadBuffer::readBigAt) instead of seek+read; needed for ORC tail.
    bool use_offset_based_read;
    /// Async wrapper only when caller enabled prefetch and the buffer supports read-at.
    bool use_async_prefetch;
    ThreadPoolCallbackRunnerUnsafe<void> async_runner;

    std::string name = "ORCInputStream";
};

class ORCInputStreamFromString : public ReadBufferFromOwnString, public ORCInputStream
{
public:
    template <typename S>
    ORCInputStreamFromString(S && s_, size_t file_size_)
        : ReadBufferFromOwnString(std::forward<S>(s_)), ORCInputStream(dynamic_cast<SeekableReadBuffer &>(*this), file_size_, false)
    {
    }
};

std::unique_ptr<ORC::InputStream>
asORCInputStream(ReadBuffer & in, const FormatSettings & settings, bool use_prefetch, std::atomic<int> & is_cancelled);

// Reads the whole file into a memory buffer, owned by the returned RandomAccessFile.
std::unique_ptr<ORC::InputStream> asORCInputStreamLoadIntoMemory(ReadBuffer & in, std::atomic<int> & is_cancelled);

/// Creates an ORC file reader; throws INCORRECT_DATA if the root type of the file is not a struct.
std::unique_ptr<ORC::Reader> createORCReader(std::unique_ptr<ORC::InputStream> stream, const ORC::ReaderOptions & options);

std::unique_ptr<ORC::SearchArgument> buildORCSearchArgument(
    const KeyCondition & key_condition, const Block & header, const ORC::Type & schema, const FormatSettings & format_settings);

class ORCColumnToCHColumn;
class NativeORCBlockInputFormat final : public IInputFormat
{
public:
    NativeORCBlockInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        const FormatSettings & format_settings_,
        bool use_prefetch_,
        size_t min_bytes_for_seek_,
        FormatFilterInfoPtr format_filter_info_);

    String getName() const override { return "ORCBlockInputFormat"; }

    void resetParser() override;

    const BlockMissingValues * getMissingValues() const override;

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

protected:
    Chunk read() override;

    void onCancel() noexcept override { is_stopped = 1; }

private:
    static VectorWithMemoryTracking<int> calculateSelectedStripes(int num_stripes, const UnorderedSetWithMemoryTracking<int> & skip_stripes);

    void prepareFileReader();
    bool prepareStripeReader();
    void prefetchStripes();

    std::unique_ptr<ORC::Reader> file_reader;
    std::unique_ptr<ORC::RowReader> stripe_reader;
    std::unique_ptr<ORCColumnToCHColumn> orc_column_to_ch_column;

    std::shared_ptr<ORC::SearchArgument> sargs;
    ORC::RowGroupFilter row_group_filter;

    // indices of columns to read from ORC file
    VectorWithMemoryTracking<UInt64> include_indices;

    BlockMissingValues block_missing_values;
    size_t approx_bytes_read_for_chunk = 0;

    const FormatSettings format_settings;
    const UnorderedSetWithMemoryTracking<int> & skip_stripes;
    const bool use_prefetch;
    const size_t min_bytes_for_seek;
    FormatFilterInfoPtr format_filter_info;

    VectorWithMemoryTracking<int> selected_stripes;
    size_t read_iterator{};
    size_t prefetch_iterator{};

    const ORC::Proto::StripeInformation * current_stripe_info = nullptr;

    std::atomic<int> is_stopped{0};
};

class NativeORCSchemaReader final : public ISchemaReader
{
public:
    NativeORCSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);

    NamesAndTypesList readSchema() override;
    std::optional<size_t> readNumberOrRows() override;
    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return true; }

    /// The parser reads only the requested columns and never touches the rest of the file,
    /// regardless of `input_format_skip_unknown_fields`.
    [[nodiscard]] bool alwaysSkipsUnknownFields() const override { return true; }

    /// The parser reads an ORC `int` source column (inferred as `Int32`) straight into the
    /// `UInt32`-backed `IPv4` destination through an explicit `Int32` -> `IPv4` read path. Any other
    /// numeric column is cast to `IPv4`, and `CAST` from a signed integer or a floating-point type
    /// into `IPv4` is not implemented (ORC has no unsigned integers), so it fails.
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override { return NumericValueIntoIPv4Column::Int32Only; }

    [[nodiscard]] bool castsStringSourceColumns() const override { return true; }

    /// The data carries named columns that the parser maps onto the destination by name.
    [[nodiscard]] bool mapsColumnsByName() const override { return true; }

    [[nodiscard]] bool allowsMissingNamedColumns() const override { return format_settings.orc.allow_missing_columns; }

    [[nodiscard]] bool usesCaseInsensitiveColumnMatching() const override { return format_settings.orc.case_insensitive_column_matching; }

private:
    void initializeIfNeeded();

    const FormatSettings format_settings;
    std::unique_ptr<ORC::Reader> file_reader;
    std::atomic<int> is_stopped{0};
    bool initialized = false;
};

class ORCColumnToCHColumn
{
public:
    using ORCColumnPtr = const ORC::ColumnVectorBatch *;
    using ORCTypePtr = const ORC::Type *;
    using ORCColumnWithType = std::pair<ORCColumnPtr, ORCTypePtr>;
    using NameToColumnPtr = UnorderedMapWithMemoryTracking<std::string, ORCColumnWithType>;

    /// `absent_columns` are proven missing from the file by Iceberg field id (see `column_mapper_`): no field of the file
    /// is read into them, and they get their `absent_column_defaults_` if any. A struct or list column whose subcolumns are
    /// requested is read with its type in `nested_table_type_hints_`, the one its fields were selected with, if it is there.
    ORCColumnToCHColumn(
        const Block & header_,
        const ORC::Type & file_schema_,
        const FormatSettings & format_settings_,
        UnorderedSetWithMemoryTracking<UInt64> count_only_fields_ = {},
        const ColumnMapper * column_mapper_ = nullptr,
        NameSet absent_columns_ = {},
        UnorderedMapWithMemoryTracking<String, Field> absent_column_defaults_ = {},
        UnorderedMapWithMemoryTracking<String, DataTypePtr> nested_table_type_hints_ = {},
        UnorderedSetWithMemoryTracking<UInt64> structs_without_field_ids_ = {},
        std::optional<UnorderedMapWithMemoryTracking<UInt64, String>> top_level_read_names_ = {});

    void orcTableToCHChunk(
        Chunk & res,
        const ORC::Type * schema,
        const ORC::ColumnVectorBatch * table,
        size_t num_rows,
        BlockMissingValues * block_missing_values = nullptr);

    void orcColumnsToCHChunk(
        Chunk & res,
        NameToColumnPtr & name_to_column_ptr,
        const Names & orc_field_names,
        size_t num_rows,
        BlockMissingValues * block_missing_values = nullptr);

private:
    ColumnWithTypeAndName readColumnFromORCColumn(
        const ORC::ColumnVectorBatch * orc_column,
        const ORC::Type * orc_type,
        const std::string & column_name,
        bool inside_nullable,
        DataTypePtr type_hint = nullptr,
        const String & mapper_path = {},
        bool union_branch = false) const;

    /// Reads an unshredded variant, a struct of binary `metadata` and `value`, as `Dynamic` or `JSON`.
    ColumnWithTypeAndName readVariantFromORCStruct(
        const ORC::ColumnVectorBatch * orc_column,
        const ORC::Type * orc_type,
        const std::string & column_name,
        const DataTypePtr & type_hint) const;

    const Block & header;
    const FormatSettings format_settings;
    /// The type tree of the file, which the read types are pruned from.
    const ORC::Type & file_schema;
    /// If false, throw exception if some columns in header not exists in arrow table.
    bool allow_missing_columns;
    bool null_as_default;
    bool case_insensitive_matching;
    bool dictionary_as_low_cardinality;
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior;
    /// ORC column ids of the struct fields that are read only for the size and the null map of their struct.
    const UnorderedSetWithMemoryTracking<UInt64> count_only_fields;
    /// Iceberg schema of the file, to fill the fields of a struct that the file does not have.
    const ColumnMapper * column_mapper;
    NameSet absent_columns;
    UnorderedMapWithMemoryTracking<String, Field> absent_column_defaults;
    UnorderedMapWithMemoryTracking<String, DataTypePtr> nested_table_type_hints;
    /// ORC column ids of the structs of the file a field of which has no Iceberg field id: their fields are matched by name,
    /// also when the fields read have one.
    const UnorderedSetWithMemoryTracking<UInt64> structs_without_field_ids;
    /// If set, the names the top-level fields are read as, by ORC column id; a field without an entry is not read.
    const std::optional<UnorderedMapWithMemoryTracking<UInt64, String>> top_level_read_names;
};
}
#endif

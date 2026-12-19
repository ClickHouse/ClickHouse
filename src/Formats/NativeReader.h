#pragma once

#include <Formats/IndexForNativeFormat.h>
#include <Formats/NativeReaderTypeCache.h>
#include <Formats/MarkInCompressedFile.h>
#include <Core/Block.h>
#include <Core/BlockMissingValues.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <memory>
#include <optional>

namespace DB
{

class CompressedReadBufferFromFile;
struct FormatSettings;

/** Deserializes the stream of blocks from the native binary format (with names and column types).
  * Designed for communication between servers.
  *
  * Can also be used to store data on disk.
  * In this case, can use the index.
  */
class NativeReader
{
public:
    /// Kinds accepted from the peer unless the caller declares its own set. `Detached` is excluded
    /// because it yields a column that does not match the declared type, which few callers handle.
    static constexpr ISerialization::KindSet default_allowed_kinds
        = ISerialization::KindSet::all().without(ISerialization::Kind::DETACHED);

    /// If a non-zero server_revision is specified, additional block information may be expected and read.
    /// The overloads without FormatSettings exist so that this header does not need its definition.
    /// With `with_defaults_masks_`, each column carries a defaults mask, as in the `NativeWithDefaults` format.
    NativeReader(ReadBuffer & istr_, UInt64 server_revision_);
    NativeReader(
        ReadBuffer & istr_,
        UInt64 server_revision_,
        std::optional<FormatSettings> format_settings_,
        ISerialization::KindSet allowed_kinds_ = default_allowed_kinds,
        bool with_defaults_masks_ = false);

    /// For cases when data structure (header) is known in advance.
    /// NOTE We may use header for data validation and/or type conversions. It is not implemented.
    NativeReader(ReadBuffer & istr_, const Block & header_, UInt64 server_revision_);
    NativeReader(
        ReadBuffer & istr_,
        const Block & header_,
        UInt64 server_revision_,
        std::optional<FormatSettings> format_settings_,
        BlockMissingValues * block_missing_values_ = nullptr,
        NativeReaderTypeCache * type_cache_ = nullptr,
        ISerialization::KindSet allowed_kinds_ = default_allowed_kinds,
        bool with_defaults_masks_ = false);

    /// For cases when we have an index. It allows to skip columns. Only columns specified in the index will be read.
    NativeReader(ReadBuffer & istr_, UInt64 server_revision_,
        IndexForNativeFormat::Blocks::const_iterator index_block_it_,
        IndexForNativeFormat::Blocks::const_iterator index_block_end_);

    [[nodiscard]] Block getHeader() const;

    /// Accept a block with no columns that declares rows, see `Block::setRowsWithoutColumns`. Such a block
    /// is a part of an intermediate result of a query, so only the reader of such a result expects it, and
    /// only from a peer at `DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT`. For every other reader it
    /// is malformed data: the consumers of an ordinary result need not expect a block that has rows and
    /// no columns.
    void setAllowRowsWithoutColumns(bool allow) { allow_rows_without_columns = allow; }

    /// Match the columns of a block with the header by position instead of by name, for a header whose
    /// names can repeat (the result of a query). The block must have exactly the columns of the header.
    void setMatchColumnsByPosition(bool match) { match_columns_by_position = match; }

    void resetParser();

    Block read();

    static void readData(
        const ISerialization & serialization,
        IColumn & column,
        ReadBuffer & istr,
        const FormatSettings * format_settings,
        size_t rows,
        const NameAndTypePair * name_and_type,
        ValueSizeMap * avg_value_size_hints_);

private:
    /// The type for a type name read from the stream, from `type_cache` when it has the name.
    DataTypePtr getTypeByName(const String & type_name);

    ReadBuffer & istr;
    Block header;
    UInt64 server_revision;
    std::shared_ptr<const FormatSettings> format_settings;
    BlockMissingValues * block_missing_values = nullptr;
    NativeReaderTypeCache * type_cache = nullptr;
    ISerialization::KindSet allowed_kinds = default_allowed_kinds;
    bool allow_rows_without_columns = false;
    bool match_columns_by_position = false;

    /// After its type, each column has a marker byte and, if the marker is 1, a mask with a byte per row.
    /// The rows where the mask is not zero take the default and have no value in the column data.
    bool with_defaults_masks = false;

    bool use_index = false;
    IndexForNativeFormat::Blocks::const_iterator index_block_it;
    IndexForNativeFormat::Blocks::const_iterator index_block_end;
    IndexOfBlockForNativeFormat::Columns::const_iterator index_column_it;

    /// Makes the header describe the current block of the index.
    void setHeaderFromIndex();

    /// If an index is specified, then `istr` must be CompressedReadBufferFromFile. Unused otherwise.
    CompressedReadBufferFromFile * istr_concrete = nullptr;

    /// avg_value_size_hints are used to reduce the number of reallocations when creating columns of variable size.
    ValueSizeMap avg_value_size_hints;
};

}

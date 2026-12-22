#pragma once

namespace DB
{

class Block;
class IColumn;
class IDataType;

/// Helps in-memory storages to extract columns from block.
/// Properly handles cases, when column is a subcolumn and when it is compressed.
ColumnPtr getColumnFromBlock(const Block & block, const NameAndTypePair & requested_column);

ColumnPtr tryGetColumnFromBlock(const Block & block, const NameAndTypePair & requested_column);
ColumnPtr tryGetSubcolumnFromBlock(const Block & block, const DataTypePtr & requested_column_type, const NameAndTypePair & requested_subcolumn);

/// Extracts a dynamic `Map` key subcolumn (`key_<k>`) of `target_owner_type` from `source_owner_col`
/// (of older `source_owner_type`) by casting only `keys` if the key type changed and casting only
/// the matched values (inserting target defaults for unmatched rows), so unrequested map entries
/// with unconvertible values are never cast. Supports `Map` and arbitrary `Array(...Map...)` nesting.
/// Returns nullptr if the types are not compatible `Map` / `Array(Map)` structures.
ColumnPtr tryExtractAlteredMapKeySubcolumn(
    const ColumnPtr & source_owner_col,
    const DataTypePtr & source_owner_type,
    const DataTypePtr & target_owner_type,
    std::string_view key_subcolumn_name);

/// The offsets of an array column stored compressed, decompressed without its elements,
/// or nullptr if they cannot be decompressed separately.
ColumnPtr tryDecompressArrayOffsets(const IDataType & type, const IColumn & column);

}

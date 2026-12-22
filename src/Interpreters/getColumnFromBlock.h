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

/// Extract a `Map` `key_<k>` / `exists_<k>` subcolumn (at top level or nested inside containers)
/// from `source_column` of `source_type` under `target_type` semantics without casting unrelated
/// sibling entries or disclosing ungranted sibling values/keys in conversion errors.
ColumnPtr extractCrossTypeMapSubcolumn(
    const ColumnPtr & source_column,
    const DataTypePtr & source_type,
    const DataTypePtr & target_type,
    std::string_view subcolumn_name);

/// The offsets of an array column stored compressed, decompressed without its elements,
/// or nullptr if they cannot be decompressed separately.
ColumnPtr tryDecompressArrayOffsets(const IDataType & type, const IColumn & column);

}

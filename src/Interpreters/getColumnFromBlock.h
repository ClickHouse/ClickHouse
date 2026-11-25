#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/NamesAndTypes.h>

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

/// The offsets of an array column stored compressed, decompressed without its elements,
/// or nullptr if they cannot be decompressed separately.
ColumnPtr tryDecompressArrayOffsets(const IDataType & type, const IColumn & column);

}

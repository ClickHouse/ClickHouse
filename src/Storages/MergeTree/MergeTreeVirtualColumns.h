#pragma once

#include <DataTypes/IDataType.h>

#include <Parsers/IAST_fwd.h>

#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreePartition.h>

#include <Core/Types.h>

namespace DB
{

struct MergeTreePartInfo;

class IMergeTreeDataPart;
class ASTAssignment;

struct RowExistsColumn
{
    static const String name;
    static const DataTypePtr type;
};

/// True only for the lightweight-delete marker assignment `_row_exists = 0` (what `DELETE FROM`
/// rewrites to). An arbitrary `_row_exists = <expr>` modifies the deletion mask and is a real update,
/// so it returns false. Used to govern `_row_exists = 0` by ALTER DELETE while keeping ALTER UPDATE
/// for any other assignment to the column.
bool isLightweightDeleteAssignment(const ASTAssignment & assignment);

struct BlockNumberColumn
{
    static const String name;
    static const DataTypePtr type;
    static const ASTPtr codec;
};

struct BlockOffsetColumn
{
    static const String name;
    static const DataTypePtr type;
    static const ASTPtr codec;
};

struct PartDataVersionColumn
{
    static const String name;
    static const DataTypePtr type;
};

struct PartitionIdColumn
{
    static const String name;
    static const DataTypePtr type;
};

struct PartitionValueColumn
{
    static const String name;
    /// The values come from `MergeTreePartition::value`, which `produced_key` computes and persists
    /// (@sa `MergeTreePartition::adjustPartitionKey`); `declared_key` is the user's `PARTITION BY`. An
    /// element takes the produced type when the declared one cannot represent every produced value.
    static DataTypePtr type(const KeyDescription & declared_key, const KeyDescription & produced_key);
};

Field getFieldForConstVirtualColumn(const String & column_name, const IMergeTreeDataPart & part_or_projection);

/// The same, for a part that is read without the table it belongs to (`mergeTreeParts`): only the
/// virtual columns that the part name itself carries can be materialized.
Field getFieldForConstVirtualColumnOfBorrowedPart(const String & column_name, const MergeTreePartInfo & part_info);

}

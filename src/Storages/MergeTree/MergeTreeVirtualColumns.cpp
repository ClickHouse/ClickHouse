#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Utils.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_IMPLEMENTED;
}

static ASTPtr getCompressionCodecDeltaLZ4()
{
    return makeASTFunction("CODEC",
        make_intrusive<ASTIdentifier>("Delta"),
        make_intrusive<ASTIdentifier>("LZ4"));
}

const String RowExistsColumn::name = "_row_exists";
const DataTypePtr RowExistsColumn::type = make_intrusive<DataTypeUInt8>();

bool isLightweightDeleteAssignment(const ASTAssignment & assignment)
{
    if (assignment.column_name != RowExistsColumn::name)
        return false;
    /// `DELETE FROM` rewrites to `_row_exists = 0`; only that exact literal is a delete. Any other
    /// expression (e.g. `_row_exists = 1` to resurrect rows) is a real update of the deletion mask.
    const auto * literal = assignment.expression()->as<ASTLiteral>();
    return literal && literal->value == Field(static_cast<UInt64>(0));
}

const String BlockNumberColumn::name = "_block_number";
const DataTypePtr BlockNumberColumn::type = make_intrusive<DataTypeUInt64>();
const ASTPtr BlockNumberColumn::codec = getCompressionCodecDeltaLZ4();

const String BlockOffsetColumn::name = "_block_offset";
const DataTypePtr BlockOffsetColumn::type = make_intrusive<DataTypeUInt64>();
const ASTPtr BlockOffsetColumn::codec = getCompressionCodecDeltaLZ4();

const String PartDataVersionColumn::name = "_part_data_version";
const DataTypePtr PartDataVersionColumn::type = make_intrusive<DataTypeUInt64>();

const String PartitionIdColumn::name = "_partition_id";
const DataTypePtr PartitionIdColumn::type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

const String PartitionValueColumn::name = "_partition_value";
DataTypePtr PartitionValueColumn::type(const KeyDescription & declared_key, const KeyDescription & produced_key)
{
    auto partition_types = declared_key.sample_block.getDataTypes();
    const auto produced_types = produced_key.sample_block.getDataTypes();
    /// Both blocks come from analysing the same PARTITION BY, so they are element-wise counterparts.
    chassert(partition_types.size() == produced_types.size());

    for (size_t i = 0, size = std::min(partition_types.size(), produced_types.size()); i < size; ++i)
        if (!canBeSafelyCast(produced_types[i], partition_types[i]))
            partition_types[i] = produced_types[i];

    return make_intrusive<DataTypeTuple>(std::move(partition_types));
}

Field getFieldForConstVirtualColumn(const String & column_name, const IMergeTreeDataPart & part_or_projection)
{
    const auto & part = part_or_projection.isProjectionPart() ? *part_or_projection.getParentPart() : part_or_projection;

    if (column_name == RowExistsColumn::name)
        return 1ULL;

    if (column_name == BlockNumberColumn::name)
        return part.info.min_block;

    if (column_name == "_part")
        return part.name;

    if (column_name == "_part_uuid")
        return part.uuid;

    if (column_name == "_partition_id")
        return part.info.getPartitionId();

    if (column_name == PartDataVersionColumn::name)
        return part.info.getDataVersion();

    if (column_name == "_partition_value")
        return Tuple(part.partition.value.begin(), part.partition.value.end());

    if (column_name == "_disk_name")
        return part.getDataPartStorage().getDiskName();

    throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Unexpected const virtual column: {}", column_name);
}

Field getFieldForConstVirtualColumnOfBorrowedPart(const String & column_name, const MergeTreePartInfo & part_info)
{
    /// A part that is read without its table has no metadata beyond its own name, so the persistent
    /// virtual columns that are not stored in the part are materialized from the part name alone.
    if (column_name == RowExistsColumn::name)
        return 1ULL;

    if (column_name == BlockNumberColumn::name)
        return part_info.min_block;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Virtual column {} cannot be filled for a part that is read without its table", column_name);
}

}

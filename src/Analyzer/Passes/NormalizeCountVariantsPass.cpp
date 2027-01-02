#include <Analyzer/Passes/NormalizeCountVariantsPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Access/ContextAccess.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_normalize_count_variants;
}

namespace
{

bool isNonNullableStoredColumn(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    const auto * column_node = node->as<ColumnNode>();
    if (!column_node || column_node->hasExpression())
        return false;

    const auto & type = column_node->getColumnType();
    if (isNullableOrLowCardinalityNullable(type) || isVariant(type) || isDynamic(type) || isNothingOrNullableNothing(type))
        return false;

    /// Subquery and view outputs can require evaluating expressions that throw.
    /// Restrict this rewrite to ordinary stored `MergeTree` columns.
    const auto source = column_node->getColumnSourceOrNull();
    const auto * table_node = source ? source->as<TableNode>() : nullptr;
    if (!table_node)
        return false;

    const auto & snapshot = table_node->getStorageSnapshot();
    const auto * merge_tree = dynamic_cast<const MergeTreeData *>(&snapshot->storage);
    if (!merge_tree || &snapshot->storage != table_node->getStorage().get())
        return false;

    const auto * column = snapshot->metadata->getColumns().tryGet(column_node->getColumnName());
    /// A column absent from older parts may evaluate its default expression on read.
    if (!column || column->default_desc.kind != ColumnDefaultKind::Default || column->default_desc.expression
        || !column->type->equals(*type))
        return false;

    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*snapshot->data);
    /// On-the-fly mutations can throw while reading a column, and `count()` may read any column, not only this one.
    /// Metadata mutations (`DROP COLUMN`, `CLEAR COLUMN`, `RENAME COLUMN`) are always in the snapshot. They can make the
    /// reader ignore a stored column of another name and evaluate its default expression, which `count()` may choose.
    if (!snapshot_data.parts || !snapshot_data.mutations_snapshot || snapshot_data.mutations_snapshot->hasDataMutations()
        || snapshot_data.mutations_snapshot->hasAlterMutations() || snapshot_data.mutations_snapshot->hasMetadataMutations()
        || snapshot_data.mutations_snapshot->getColumnsChangedOnFly().contains(column_node->getColumnName())
        || merge_tree->hasEnabledMaskingPolicies(context))
        return false;

    /// The planner checks `SELECT` only for the columns left in the query, and `count()` passes with a grant on any column.
    /// Keep the argument if the user may not read it, so that the query is denied as without the rewrite.
    const auto & storage_id = table_node->getStorageID();
    if (!context->getAccess()->isGranted(AccessType::SELECT, storage_id.getDatabaseName(), storage_id.getTableName(), column_node->getColumnName()))
        return false;

    return true;
}

/// `count` without arguments reads whichever stored column is the cheapest, not the counted one.
/// Pending type changes can throw on read even with on-the-fly mutations disabled, because then
/// the mutations snapshot omits them. So require that every stored column of every captured part
/// is read without a conversion, and that a column absent from a part does not evaluate an expression.
/// Inspect the captured parts, since a mutation can finish after the snapshot was taken.
/// The result depends only on the list of columns of a part, and parts share the lists interned per table,
/// so check each distinct list once: a table with many parts and many columns does not pay parts times columns.
bool areAllStoredColumnsReadWithoutConversion(const StorageSnapshot & snapshot)
{
    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*snapshot.data);
    const auto & columns = snapshot.metadata->getColumns();
    const auto physical_columns = columns.getAllPhysical();

    UnorderedSetWithMemoryTracking<const NamesAndTypesList *> checked_part_columns;
    for (const auto & part : *snapshot_data.parts)
    {
        if (!checked_part_columns.insert(&part.data_part->getColumns()).second)
            continue;

        for (const auto & physical_column : physical_columns)
        {
            const auto stored_column = part.data_part->tryGetColumn(physical_column.name);
            if (stored_column)
            {
                if (!stored_column->type->equals(*physical_column.type))
                    return false;
            }
            else
            {
                const auto * column = columns.tryGet(physical_column.name);
                if (!column || column->default_desc.expression)
                    return false;
            }
        }
    }

    return true;
}

class NormalizeCountVariantsVisitor : public InDepthQueryTreeVisitorWithContext<NormalizeCountVariantsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<NormalizeCountVariantsVisitor>;
    using Base::Base;

    bool isEligibleColumnArgument(const QueryTreeNodePtr & node)
    {
        if (!isNonNullableStoredColumn(node, getContext()))
            return false;

        const auto & snapshot = node->as<ColumnNode &>().getColumnSource()->as<TableNode &>().getStorageSnapshot();
        auto [it, inserted] = all_stored_columns_read_without_conversion.try_emplace(snapshot.get(), false);
        if (inserted)
            it->second = areAllStoredColumnsReadWithoutConversion(*snapshot);
        return it->second;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_normalize_count_variants])
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall() || (function_node->getFunctionName() != "count" && function_node->getFunctionName() != "sum"))
            return;

        if (function_node->getArguments().getNodes().size() != 1)
            return;

        /// forbid the optimization if return value of sum() and count() differs:
        /// count() returns only UInt64 type, while sum() could return Nullable().
        if (!function_node->getResultType()->equals(DataTypeUInt64()))
            return;

        auto & first_argument = function_node->getArguments().getNodes()[0];
        auto * first_argument_constant_node = first_argument->as<ConstantNode>();
        /// The column, not a `Field`: a constant argument of `count` can be too large to be a `Field`.
        if (function_node->getFunctionName() == "count"
            && ((first_argument_constant_node && !first_argument_constant_node->getColumn()->isNullAt(0))
                || isEligibleColumnArgument(first_argument)))
        {
            function_node->getArguments().getNodes().clear();
            resolveAggregateFunctionNodeByName(*function_node, "count");
        }
        else if (function_node->getFunctionName() == "sum" && first_argument_constant_node &&
            first_argument_constant_node->getValue().getType() == Field::Types::UInt64 &&
            first_argument_constant_node->getValue().safeGet<UInt64>() == 1)
        {
            function_node->getArguments().getNodes().clear();
            resolveAggregateFunctionNodeByName(*function_node, "count");
        }
    }

private:
    /// The check inspects every column of every captured part, so do it once per table snapshot.
    UnorderedMapWithMemoryTracking<const StorageSnapshot *, bool> all_stored_columns_read_without_conversion;
};

}

void NormalizeCountVariantsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    NormalizeCountVariantsVisitor visitor(context);
    visitor.visit(query_tree_node);
}

}

#include <Interpreters/TensorScalar.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <Interpreters/Context.h>
#include <Interpreters/TensorWeightCache.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>
#include <Common/ProfileEvents.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/typeid_cast.h>


namespace ProfileEvents
{
    extern const Event TensorWeightCacheHits;
    extern const Event TensorWeightCacheMisses;
}

namespace DB
{

namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsBool final;
    extern const SettingsDouble limit;
    extern const SettingsDouble offset;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode_leaf;
}

namespace
{

bool isTensor(const DataTypePtr & type)
{
    if (!typeid_cast<const DataTypeFixedArray *>(type.get()))
        return false;
    DataTypePtr element = type;
    while (const auto * array = typeid_cast<const DataTypeFixedArray *>(element.get()))
        element = array->getNestedType();
    switch (element->getTypeId())
    {
        case TypeIndex::Float32:
        case TypeIndex::Float64:
        case TypeIndex::UInt32:
        case TypeIndex::Int8:
            return true;
        default:
            return false;
    }
}

/// Settings that change what a subquery returns, or let it return a part of the result.
bool hasSpecialSettings(const Settings & settings)
{
    return settings[Setting::final]
        || !settings[Setting::apply_deleted_mask]
        || !settings[Setting::additional_table_filters].value.empty()
        || !settings[Setting::additional_result_filter].value.empty()
        || settings[Setting::limit] != 0
        || settings[Setting::offset] != 0
        || settings[Setting::read_overflow_mode] != OverflowMode::THROW
        || settings[Setting::read_overflow_mode_leaf] != OverflowMode::THROW
        || settings[Setting::timeout_overflow_mode] != OverflowMode::THROW
        || settings[Setting::timeout_overflow_mode_leaf] != OverflowMode::THROW;
}

/// A column that is stored in the table. A default expression can give different values for the same parts.
bool addStoredColumn(const IQueryTreeNode & node, const IQueryTreeNode & table, const ColumnsDescription & columns, Names & names)
{
    const auto * column = node.as<ColumnNode>();
    if (!column || column->hasExpression() || column->getColumnSourceOrNull().get() != &table
        || !columns.hasPhysical(column->getColumnName()) || columns.hasDefault(column->getColumnName()))
        return false;
    names.push_back(column->getColumnName());
    return true;
}

/// Comparisons of columns with constants for equality, joined by `and`.
bool addColumnsOfFilter(const IQueryTreeNode & node, const IQueryTreeNode & table, const ColumnsDescription & columns, Names & names)
{
    const auto * function = node.as<FunctionNode>();
    if (!function)
        return false;
    const auto & arguments = function->getArguments().getNodes();
    if (function->getFunctionName() == "and")
        return std::ranges::all_of(arguments, [&](const auto & argument) { return addColumnsOfFilter(*argument, table, columns, names); });
    return function->getFunctionName() == "equals" && arguments.size() == 2
        && std::ranges::all_of(arguments, [&](const auto & argument)
            { return argument->template as<ConstantNode>() || addStoredColumn(*argument, table, columns, names); });
}

}

std::optional<TensorScalar> TensorScalar::tryCreate(const IQueryTreeNode & subquery, const ContextPtr & context)
{
    const auto cache = context->getTensorWeightCache();
    if (!cache || cache->maxSizeInBytes() == 0 || context->getCurrentTransaction() || hasSpecialSettings(context->getSettingsRef()))
        return {};

    const auto * query = subquery.as<QueryNode>();
    if (!query || query->getProjection().getNodes().size() != 1 || query->getProjectionColumns().size() != 1
        || !isTensor(query->getProjectionColumns()[0].type))
        return {};
    if (query->hasSettingsChanges() || query->isRecursiveWith() || query->isDistinct() || query->isGroupByWithTotals()
        || query->isGroupByWithRollup() || query->isGroupByWithCube() || query->isGroupByWithGroupingSets() || query->isShuffle())
        return {};
    /// Anything but the table, the column and the filter.
    for (const auto & child : query->getChildren())
    {
        if (!child || child.get() == &query->getJoinTree() || child == query->getProjectionNode() || (query->hasWhere() && child == query->getWhere()))
            continue;
        const auto * list = child->as<ListNode>();
        if (!list || !list->getNodes().empty())
            return {};
    }

    const auto * table_node = query->getJoinTree().as<TableNode>();
    if (!table_node || table_node->hasTableExpressionModifiers() || table_node->isRecursiveCTETable() || table_node->getMaterializedCTE())
        return {};
    const auto table = castStorage<MergeTreeData>(table_node->getStorage(), DeferredTable::Load);
    const auto & snapshot = table_node->getStorageSnapshot();
    if (!table || !snapshot || table->hasEnabledMaskingPolicies(context))
        return {};
    const auto * data = dynamic_cast<const MergeTreeData::SnapshotData *>(snapshot->data.get());
    if (!data || !data->parts || !data->mutations_snapshot || data->uk_read_snapshot)
        return {};
    const auto & mutations = *data->mutations_snapshot;
    if (mutations.hasPatchParts() || mutations.hasDataMutations() || mutations.hasAlterMutations() || mutations.hasMetadataMutations())
        return {};

    const auto & storage_id = table_node->getStorageID();
    const auto & columns = snapshot->metadata->getColumns();
    Names names;
    if (!addStoredColumn(*query->getProjection().getNodes()[0], *table_node, columns, names)
        || (query->hasWhere() && !addColumnsOfFilter(*query->getWhere(), *table_node, columns, names)))
        return {};

    /// The tensors are shared by all users.
    const auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        return {};
    context->checkAccess(AccessType::SELECT, storage_id, columns.getColumnNamesForSelectAccessCheck(names, context, storage_id));

    const auto & projection = query->getProjectionColumns()[0];
    SipHash hash;
    hash.update(std::string_view("scalar"));
    const auto update = [&](const String & value)
    {
        hash.update(value.size());
        hash.update(value);
    };
    const auto query_hash = subquery.getTreeHash({.compare_aliases = false});
    hash.update(query_hash.low64);
    hash.update(query_hash.high64);
    update(projection.type->getName());
    hash.update(table->getStorageID().uuid);
    update(table->getStorageID().getFullTableName());
    hash.update(snapshot->metadata->getMetadataVersion());
    hash.update(data->parts->size());
    for (const auto & part : *data->parts)
    {
        update(part.data_part->name);
        const auto checksum = part.data_part->checksums.getTotalChecksumUInt128();
        hash.update(checksum.low64);
        hash.update(checksum.high64);
    }

    if (context->hasQueryContext())
        context->getQueryContext()->addQueryAccessInfo(storage_id, names);
    return TensorScalar{.key = hash.get128(), .type = projection.type, .name = projection.name};
}

ColumnPtr TensorScalar::tryGet(const ContextPtr & context) const
{
    const auto weights = context->getTensorWeightCache()->get(key);
    ProfileEvents::increment(weights ? ProfileEvents::TensorWeightCacheHits : ProfileEvents::TensorWeightCacheMisses);
    return weights ? weights->columns.at(0) : nullptr;
}

ColumnPtr TensorScalar::add(const IColumn & column, const ContextPtr & context) const
{
    /// Freed under it too, see `makeServerOwned`.
    ServerOwnedMemoryScope tensor_not_charged_to_the_query;
    auto weights = makeServerOwned<TensorWeights>();
    auto copy = column.cloneEmpty();
    copy->reserve(1);
    copy->insertRangeFrom(column, 0, column.size());
    weights->allocated_bytes = copy->allocatedBytes();
    weights->columns.push_back(std::move(copy));

    const auto cache = context->getTensorWeightCache();
    cache->set(key, weights);
    cache->addScalar(weights);
    return weights->columns.at(0);
}

}

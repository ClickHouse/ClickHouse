#include <Analyzer/TableNode.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Interpreters/MaterializedCTE.h>
#include <Parsers/ASTIdentifier.h>

#include <DataTypes/DataTypesNumber.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageView.h>

#include <Parsers/IAST.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>

#include <Core/Settings.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <base/defines.h>

namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace
{

MaterializedCTEPtr extractCTE(StoragePtr storage)
{
    auto * storage_memory = typeid_cast<StorageMemory *>(storage.get());
    if (!storage_memory)
        return {};
    return storage_memory->getMaterializedCTE();
}

/// Each call to a parameterized view with a different set of argument values produces a fresh
/// `StorageView` that carries the substituted inner query but shares the original `StorageID`.
/// Return the hash of that query so `isEqualImpl` and `updateTreeHashImpl` can distinguish such
/// storages by content.
///
/// The hash is computed once per node: the inner query can be very large, and the tree hash of
/// every expression that references a column of the view descends into this node, so traversing
/// the query on every call made analysis of large parameterized view trees several times slower.
std::optional<IASTHash> getParameterizedViewQueryHash(const StoragePtr & storage, const StorageSnapshotPtr & storage_snapshot)
{
    if (!storage)
        return {};
    const auto * view = storage->as<StorageView>();
    if (!view || !view->isParameterizedView())
        return {};
    return storage_snapshot->metadata->getSelectQuery().inner_query->getTreeHash(/*ignore_aliases=*/false);
}

}

TableNode::TableNode(StoragePtr storage_, StorageID storage_id_, TableLockHolder storage_lock_, StorageSnapshotPtr storage_snapshot_)
    : ITableExpressionNode(children_size)
    , storage(std::move(storage_))
    , storage_id(std::move(storage_id_))
    , storage_lock(std::move(storage_lock_))
    , storage_metadata(storage_snapshot_->metadata)
    , storage_snapshot(std::move(storage_snapshot_))
    , materialized_cte(extractCTE(storage))
    , parameterized_view_query_hash(getParameterizedViewQueryHash(storage, storage_snapshot))
{}

TableNode::TableNode(
    CloneTag,
    StoragePtr storage_,
    StorageID storage_id_,
    TableLockHolder storage_lock_,
    StorageSnapshotPtr storage_snapshot_,
    std::optional<IASTHash> parameterized_view_query_hash_)
    : ITableExpressionNode(children_size)
    , storage(std::move(storage_))
    , storage_id(std::move(storage_id_))
    , storage_lock(std::move(storage_lock_))
    , storage_metadata(storage_snapshot_->metadata)
    , storage_snapshot(std::move(storage_snapshot_))
    , parameterized_view_query_hash(std::move(parameterized_view_query_hash_))
{}

TableNode::TableNode(StoragePtr storage_, TableLockHolder storage_lock_, StorageSnapshotPtr storage_snapshot_)
    : ITableExpressionNode(children_size)
    , storage(std::move(storage_))
    , storage_id(storage->getStorageID())
    , storage_lock(std::move(storage_lock_))
    , storage_metadata(storage_snapshot_->metadata)
    , storage_snapshot(std::move(storage_snapshot_))
    , materialized_cte(extractCTE(storage))
    , parameterized_view_query_hash(getParameterizedViewQueryHash(storage, storage_snapshot))
{
}

TableNode::TableNode(StoragePtr storage_, const ContextPtr & context)
    : ITableExpressionNode(children_size)
    , storage(std::move(storage_))
    , storage_id(storage->getStorageID())
    , storage_lock(storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]))
    , storage_metadata(storage->getInMemoryMetadataPtr(context, false))
    , storage_snapshot(storage->getStorageSnapshot(storage_metadata, context))
    , materialized_cte(extractCTE(storage))
    , parameterized_view_query_hash(getParameterizedViewQueryHash(storage, storage_snapshot))
{
}

TableNode::TableNode(
    const std::string & cte_name_,
    QueryTreeNodePtr materialized_cte_subquery_,
    const ContextPtr & context_)
    : TableNode(
        std::make_shared<StorageDummy>(
            StorageID{"_dummy", "_materialized_cte_" + cte_name_},
            ColumnsDescription{NamesAndTypesList{{"_dummy", std::make_shared<DataTypeUInt8>()}}}),
        context_)
{
    materialized_cte = std::make_shared<MaterializedCTE>(cte_name_);
    children[materialized_cte_subquery_index] = std::move(materialized_cte_subquery_);
    setTemporaryTableName(materialized_cte->temporary_table_name);
}

void TableNode::finalizeMaterializedCTE(TemporaryTableHolder temporary_table_holder_, const ContextPtr & context_)
{
    auto real_storage = temporary_table_holder_.getTable();
    materialized_cte->storage = real_storage;
    materialized_cte->table_holder = std::move(temporary_table_holder_);
    typeid_cast<StorageMemory *>(real_storage.get())->setMaterializedCTE(materialized_cte);
    updateStorage(std::move(real_storage), context_);
}

void TableNode::adoptMaterializedCTE(MaterializedCTEPtr materialized_cte_, const ContextPtr & context_)
{
    chassert(isMaterializedCTE());
    chassert(materialized_cte_ && materialized_cte_->isStorageInitialized());
    materialized_cte = std::move(materialized_cte_);
    setTemporaryTableName(materialized_cte->temporary_table_name);
    updateStorage(materialized_cte->storage, context_);
}

void TableNode::updateStorage(StoragePtr storage_value, const ContextPtr & context)
{
    storage = std::move(storage_value);
    storage_id = storage->getStorageID();
    storage_lock = storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);

    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
    storage_snapshot = storage->getStorageSnapshot(metadata_snapshot, context);

    if (table_expression_modifiers)
        storage_snapshot = storage_snapshot->clone(extendMetadataWithModifiers(storage_snapshot->metadata, *table_expression_modifiers), storage_snapshot->data);

    parameterized_view_query_hash = getParameterizedViewQueryHash(storage, storage_snapshot);
}

void TableNode::replaceStorage(StoragePtr storage_value, StorageSnapshotPtr storage_snapshot_value)
{
    storage = std::move(storage_value);
    storage_metadata = storage_snapshot_value->metadata;
    storage_snapshot = std::move(storage_snapshot_value);
}

void TableNode::setTableExpressionModifiers(TableExpressionModifiers table_expression_modifiers_value)
{
    table_expression_modifiers = std::move(table_expression_modifiers_value);

    if (storage_snapshot)
        storage_snapshot = storage_snapshot->clone(extendMetadataWithModifiers(storage_snapshot->metadata, *table_expression_modifiers), storage_snapshot->data);
}

void TableNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "TABLE id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    buffer << ", table_name: " << storage_id.getFullNameNotQuoted();

    if (!temporary_table_name.empty())
        buffer << ", temporary_table_name: " << temporary_table_name;

    if (table_expression_modifiers)
    {
        buffer << ", ";
        table_expression_modifiers->dump(buffer);
    }

    if (isMaterializedCTE())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "MATERIALIZED CTE SUBQUERY\n";
        getMaterializedCTESubquery()->dumpTreeImpl(buffer, format_state, indent + 4);
    }
}

bool TableNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const
{
    const auto & rhs_typed = assert_cast<const TableNode &>(rhs);
    if (storage_id != rhs_typed.storage_id
        || table_expression_modifiers != rhs_typed.table_expression_modifiers
        || temporary_table_name != rhs_typed.temporary_table_name
        || temporary_table_name_quote != rhs_typed.temporary_table_name_quote
        || pinned_column_names != rhs_typed.pinned_column_names)
        return false;

    /// Parameterized views: two calls with different argument values share the same `StorageID` but
    /// hold different substituted queries. Compare the substituted queries so downstream passes that
    /// key off the tree hash (e.g. `PreparedSets` in `CollectSets`) do not collapse them.
    return parameterized_view_query_hash == rhs_typed.parameterized_view_query_hash;
}

void TableNode::updateTreeHashImpl(HashState & state, CompareOptions) const
{
    if (!temporary_table_name.empty())
    {
        state.update(temporary_table_name.size());
        state.update(temporary_table_name);
        if (temporary_table_name_quote != IdentifierPartQuote::Unquoted)
            state.update(static_cast<UInt8>(temporary_table_name_quote));
    }
    else
    {
        // In case of cross-replication we don't know what database is used for the table.
        // `storage_id.hasDatabase()` can return false only on the initiator node.
        // Each shard will use the default database (in the case of cross-replication shards may have different defaults).
        if (storage_id.hasDatabase())
        {
            /// 0 is never the length of an alias or a table name, so an aliased table cannot hash like a qualified one.
            state.update(size_t{0});
            state.update(storage_id.database_name.size());
            state.update(storage_id.database_name);
        }
        state.update(storage_id.table_name.size());
        state.update(storage_id.table_name);
    }

    for (const auto & pinned_name : pinned_column_names)
    {
        state.update(pinned_name.size());
        state.update(pinned_name);
    }

    if (table_expression_modifiers)
        table_expression_modifiers->updateTreeHash(state);

    /// See note in `isEqualImpl`: parameterized-view calls reuse the same `StorageID`, so we mix in
    /// the substituted inner query to keep distinct argument values hashing to distinct values.
    if (parameterized_view_query_hash)
    {
        state.update(parameterized_view_query_hash->low64);
        state.update(parameterized_view_query_hash->high64);
    }
}

QueryTreeNodePtr TableNode::cloneImpl() const
{
    auto result_table_node = std::shared_ptr<TableNode>(
        new TableNode(CloneTag{}, storage, storage_id, storage_lock, storage_snapshot, parameterized_view_query_hash));
    result_table_node->table_expression_modifiers = table_expression_modifiers;
    result_table_node->temporary_table_name = temporary_table_name;
    result_table_node->temporary_table_name_quote = temporary_table_name_quote;
    result_table_node->pinned_column_names = pinned_column_names;

    result_table_node->materialized_cte = materialized_cte;

    return result_table_node;
}

ASTPtr TableNode::toASTImpl(const ConvertToASTOptions & /* options */) const
{
    return toASTIdentifier();
}

boost::intrusive_ptr<ASTTableIdentifier> TableNode::toASTIdentifier() const
{
    if (!temporary_table_name.empty())
        return make_intrusive<ASTTableIdentifier>(IdentifierName({IdentifierPart{temporary_table_name, temporary_table_name_quote}}));

    // In case of cross-replication we don't know what database is used for the table.
    // `storage_id.hasDatabase()` can return false only on the initiator node.
    // Each shard will use the default database (in the case of cross-replication shards may have different defaults).
    if (!storage_id.hasDatabase())
        return make_intrusive<ASTTableIdentifier>(storage_id.getTableName());
    return make_intrusive<ASTTableIdentifier>(storage_id.getDatabaseName(), storage_id.getTableName());
}

}

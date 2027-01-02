#include <Storages/StorageAlias.h>
#include <Storages/AlterCommands.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageTableProxy.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Interpreters/Access/RowPolicyAlterColumns.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/BlockIO.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Core/Settings.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Databases/IDatabase.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool use_strict_insert_block_limits;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsUInt64 parallel_distributed_insert_select;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
}

namespace
{

/// A table of a database with `lazy_load_tables` is kept in the catalog as a stand-in that creates the
/// real storage on first access, so an engine predicate asked of the catalog pointer describes the stand-in.
StoragePtr resolveLazyStandIn(const StoragePtr & storage)
{
    if (const auto stand_in = std::dynamic_pointer_cast<StorageTableProxy>(storage))
        return stand_in->getNested();
    return storage;
}

}

StorageAlias::StorageAlias(
    const StorageID & table_id_,
    ContextPtr context_,
    const String & target_database_,
    const String & target_table_,
    StoragePtr bound_target_)
    : IStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , target_database(target_database_)
    , target_table(target_table_)
    , bound_target(std::move(bound_target_))
{
}

namespace
{

/// The lookups of targets that were made with a context on this thread, for the query of the thread:
/// the context of the last lookup of each alias. See `StorageAlias::getLookupContext`.
struct LookupContextsOfThread
{
    /// The query the lookups were made for. The lookups of another query are of no use, and they are dropped.
    ContextWeakPtr query_context;
    MapWithMemoryTracking<std::weak_ptr<const IStorage>, ContextWeakPtr, std::owner_less<>> contexts;

    void setQuery(const ContextPtr & query_context_)
    {
        if (query_context.lock() == query_context_)
            return;
        contexts.clear();
        query_context = query_context_;
    }
};

thread_local LookupContextsOfThread lookup_contexts_of_thread;

}

ContextPtr StorageAlias::getLookupContext(const ContextPtr & caller_context) const
{
    /// The methods of `IStorage` are called while a query is analyzed and planned, on a thread of that query.
    auto query_context = CurrentThread::tryGetQueryContext();

    if (caller_context)
    {
        if (query_context)
        {
            lookup_contexts_of_thread.setQuery(query_context);
            lookup_contexts_of_thread.contexts[weak_from_this()] = caller_context;
        }
        return caller_context;
    }

    /// Most of the forwarded methods of `IStorage` receive no context.
    if (!query_context)
        return getContext();

    /// The query context of the thread is not always the one the table is used for: the body of a view with
    /// `SQL SECURITY DEFINER` or `NONE` is analyzed and planned with a context of its own, for another user.
    /// Whoever uses the table asks for its metadata with that context first, on the same thread, so a method
    /// without a context acts for the context of the last lookup of this alias, if it is a part of the same query.
    /// The contexts are kept for each alias: a query, and the body of a view, uses several of them at once.
    lookup_contexts_of_thread.setQuery(query_context);
    if (auto it = lookup_contexts_of_thread.contexts.find(weak_from_this()); it != lookup_contexts_of_thread.contexts.end())
    {
        if (auto context = it->second.lock())
        {
            auto process_list_element = context->getProcessListElement();
            if (context == query_context || (process_list_element && process_list_element == query_context->getProcessListElement()))
                return context;
        }
    }

    return query_context;
}

StoragePtr StorageAlias::lookupTarget(const ContextPtr & lookup_context, bool throw_if_not_found) const
{
    /// Not `DatabaseCatalog::getTable`: it keeps the storages of a query in a cache, and holds a lock of the cache
    /// while a table is looked up. The target of an alias is asked for inside such a lookup, when a database
    /// builds a table out of other tables (e.g. `Remote`), so a lookup through the cache would wait for itself.
    std::optional<Exception> exception;
    auto target = DatabaseCatalog::instance().getTableImpl(
        StorageID(target_database, target_table), lookup_context, throw_if_not_found ? &exception : nullptr).second;
    if (!target && throw_if_not_found)
        throw Exception(*exception);
    return target;
}

bool StorageAlias::isMergeTree() const
{
    auto target = tryGetTargetTable();
    return target && resolveLazyStandIn(target)->isMergeTree();
}

bool StorageAlias::producesMergeableState(const ContextPtr & query_context) const
{
    auto target = tryGetTargetTable();
    return target && resolveLazyStandIn(target)->producesMergeableState(query_context);
}

StoragePtr StorageAlias::getTargetTable(std::optional<TargetAccess> access_check) const
{
    /// Table-level access check only. Column-level checks resolve subcolumns against the target
    /// metadata snapshot, so they are done by the caller that owns that snapshot (see `StorageAlias::read`).
    if (access_check)
        access_check->context->checkAccess(access_check->access_type, target_database, target_table);

    return getTargetTable(access_check ? access_check->context : nullptr);
}

StoragePtr StorageAlias::getTargetTable(const ContextPtr & query_context) const
{
    /// A chain of aliases can lead back to itself, and each method that is forwarded to the target recurses along it.
    checkStackSize();

    if (bound_target)
        return bound_target;

    return lookupTarget(getLookupContext(query_context), /*throw_if_not_found=*/ true);
}

StoragePtr StorageAlias::tryGetTargetTableOrThrowIfDenied(const ContextPtr & query_context) const
{
    /// See `getTargetTable`.
    checkStackSize();

    if (bound_target)
        return bound_target;

    return lookupTarget(getLookupContext(query_context), /*throw_if_not_found=*/ false);
}

StoragePtr StorageAlias::tryGetTargetTable(const ContextPtr & query_context) const
{
    try
    {
        return tryGetTargetTableOrThrowIfDenied(query_context);
    }
    catch (const Exception & e)
    {
        /// A database that creates its tables on demand refuses a caller without the grant on the data source.
        /// The callers of this method only describe the target (in system tables, for optimizations), and to this
        /// caller there is nothing to describe. An operation on the target uses `getTargetTable` and is refused.
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            return nullptr;
        throw;
    }
}

StoragePtr StorageAlias::bindTarget(const ContextPtr & lookup_context, bool throw_if_denied) const
{
    /// See `getTargetTable`.
    checkStackSize();

    /// Also when the target is bound already: that one was resolved for the caller of the lookup that created this alias.
    StoragePtr target;
    try
    {
        target = lookupTarget(lookup_context, /*throw_if_not_found=*/ false);
    }
    catch (const Exception & e)
    {
        /// See `tryGetTargetTable`.
        if (throw_if_denied || e.code() != ErrorCodes::ACCESS_DENIED)
            throw;
    }

    if (!target)
        return nullptr;
    return std::make_shared<StorageAlias>(getStorageID(), getContext(), target_database, target_table, std::move(target));
}

bool StorageAlias::isDeclaredTargetGranted(ContextPtr query_context, AccessType access_type, const String & column_name) const
{
    if (!query_context)
        return false;

    auto access = query_context->getAccess();
    if (column_name.empty())
        return access->isGranted(access_type, target_database, target_table);

    return access->isGranted(access_type, target_database, target_table, column_name);
}

void StorageAlias::checkTargetGrantedIfAlias(
    const StoragePtr & storage, const ContextPtr & query_context, AccessType access_type, const StorageID & table_id)
{
    if (const auto * alias = storage ? storage->as<StorageAlias>() : nullptr;
        alias && !alias->isTargetTableGranted(query_context, access_type, {}))
        throw Exception(
            ErrorCodes::ACCESS_DENIED, "Not enough privileges to access the table that {} points to", table_id.getNameForLogs());
}

NameSet StorageAlias::filterColumnsGrantedThroughChain(
    ContextPtr query_context, AccessType access_type, const Names & column_names) const
{
    /// `getInMemoryMetadataPtr` forwards through nested aliases, so a caller reads the metadata of the
    /// chain's last table, and `read` authorizes every hop by re-entering `read` on each one.
    NameSet granted(column_names.begin(), column_names.end());
    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> authorized;
    const StorageAlias * alias = this;
    /// Owns the storage `alias` points into, from the second hop on.
    StoragePtr alias_holder;

    while (!granted.empty())
    {
        /// A table-level grant covers every column of that table, so one table-level question answers
        /// the whole per-column pass. Asking it is only a saving where it replaces more than one check.
        const bool whole_table_granted
            = granted.size() > 1 && alias->isDeclaredTargetGranted(query_context, access_type, {});

        if (!whole_table_granted)
        {
            std::erase_if(granted, [&](const String & column_name)
            { return !alias->isDeclaredTargetGranted(query_context, access_type, column_name); });
            if (granted.empty())
                break;
        }

        /// A cyclic chain is loadable state, so a repeated name means there is no final table left to
        /// reach, and every name in the chain is authorized.
        if (!authorized.emplace(alias->target_database, alias->target_table).second)
            break;
        if (alias->isTargetInExternalDatabase())
            break;

        alias_holder = alias->tryGetTargetTable(query_context);
        alias = alias_holder ? alias_holder->as<StorageAlias>() : nullptr;
        if (!alias)
            break;
    }

    return granted;
}

std::vector<std::pair<String, String>> StorageAlias::getTargetChain() const
{
    std::vector<std::pair<String, String>> chain;
    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> visited;
    const StorageAlias * alias = this;
    /// Owns the storage `alias` points into, from the second hop on.
    StoragePtr alias_holder;

    while (alias && visited.emplace(alias->target_database, alias->target_table).second)
    {
        chain.emplace_back(alias->target_database, alias->target_table);
        alias_holder = alias->tryGetTargetTable();
        alias = alias_holder ? alias_holder->as<StorageAlias>() : nullptr;
    }

    return chain;
}

NameSet StorageAlias::filterColumnsSelectableThroughChain(
    ContextPtr query_context, const ColumnsDescription & columns, const Names & column_names) const
{
    NameSet selectable(column_names.begin(), column_names.end());
    auto access = query_context->getAccess();
    for (const auto & [database, table] : getTargetChain())
    {
        if (selectable.empty())
            break;
        const StorageID table_id(database, table);
        std::erase_if(selectable, [&](const String & column_name)
        {
            return !access->isGranted(
                AccessType::SELECT,
                database,
                table,
                columns.getColumnNamesForSelectAccessCheck({column_name}, query_context, table_id).front());
        });
    }
    return selectable;
}

bool StorageAlias::isTargetTableGranted(ContextPtr query_context, AccessType access_type, const String & column_name) const
{
    return !filterColumnsGrantedThroughChain(query_context, access_type, {column_name}).empty();
}

std::optional<IStorage::ColumnSizeByName> StorageAlias::tryGetColumnSizes(const ContextPtr & query_context) const
{
    auto target = tryGetTargetTable(query_context);
    if (!target)
        return std::nullopt;

    auto sizes = target->tryGetColumnSizes(query_context);
    if (sizes)
    {
        Names names;
        for (const auto & [name, _] : *sizes)
            names.push_back(name);
        auto granted = filterColumnsGrantedThroughChain(query_context, AccessType::SHOW_COLUMNS, names);
        std::erase_if(*sizes, [&](const auto & column_size) { return !granted.contains(column_size.first); });
    }
    return sizes;
}

/// AliasSink: Writes data to the target table using full INSERT pipeline
/// which triggers materialized views on the target table.
class AliasSink final : public SinkToStorage, WithContext
{
public:
    AliasSink(
        StorageAlias & storage_,
        ContextPtr context_,
        const StorageMetadataPtr & metadata_snapshot_,
        bool async_insert_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , WithContext(context_)
        , storage(storage_)
        , insert_header(getHeader())
        , async_insert(async_insert_)
    {
        /// A MATERIALIZED column without an expression is computed by the storage behind the target, which rejects an explicit value.
        const auto & columns = metadata_snapshot_->getColumns();
        for (const auto & column : columns.getMaterialized())
            if (!columns.hasDefault(column.name))
                insert_header.erase(column.name);
    }

    ~AliasSink() override
    {
        /// On cancellation without an exception (e.g. `KILL QUERY`) neither
        /// onFinish() nor onException() runs, leaving the nested executor started but unfinished.
        /// Cancel it so ~PushingPipelineExecutor's finished-or-unwinding invariant holds.
        if (executor)
        {
            try
            {
                executor->cancel();
            }
            catch (...)
            {
                tryLogCurrentException("AliasSink");
            }
        }
    }

    String getName() const override { return "AliasSink"; }

    void setCheckPreconditionsOnStart(bool value) override { check_preconditions_on_start = value; }

    void onStart() override
    {
        StoragePtr target = storage.getTargetTable(getContext());

        std::unique_ptr<ASTInsertQuery> insert = std::make_unique<ASTInsertQuery>();
        insert->table_id = target->getStorageID();

        auto insert_columns = make_intrusive<ASTExpressionList>();
        for (const auto & column : insert_header)
            insert_columns->children.push_back(make_intrusive<ASTIdentifier>(column.name));
        insert->columns = insert_columns;
        insert->children.push_back(insert_columns);

        ASTPtr query_ptr(insert.release());

        auto insert_context = Context::createCopy(getContext());
        insert_context->makeQueryContext();
        /// A part of the outer query: plan it from the same snapshot.
        insert_context->shareQueryMaxThreadsSnapshot(*getContext());
        if (getContext()->hasQueryContext())
            insert_context->setQueryAccessInfo(getContext()->getQueryContext()->getQueryAccessInfoPtr());
        addInterpreterContext(insert_context);

        /// This sink is one branch of the outer query's `max_insert_threads` fan-out (or its only
        /// stream). Keep the nested INSERT single-stream: with the outer fan-out already in place,
        /// letting every branch fan out again would multiply the number of real sink branches (part
        /// writers, squashing and compression buffers) up to `max_insert_threads^2`, exceeding the
        /// budget the user allowed for this INSERT.
        insert_context->setSetting("max_insert_threads", 1);

        /// Thread the outer async-insert flag into the nested target pipeline so INSERT through
        /// Alias matches a direct insert: async batches select async dedup settings and skip the
        /// strict block-limit squashing that would slice their multi-token DeduplicationInfo and
        /// break its row/offset invariant.
        /// A direct INSERT has already squashed these chunks, and groups squashed after the fan-out depend on scheduling, so a retry
        /// would hash differently. Under strict limits the chunks of a view are also squashed before getting their deduplication info.
        const bool fed_by_view = getContext()->getInsertSource() == InsertSource::MaterializedView;
        const bool already_squashed
            = !fed_by_view || (!async_insert && insert_context->getSettingsRef()[Setting::use_strict_insert_block_limits]);
        InterpreterInsertQuery interpreter(
            query_ptr,
            insert_context,
            /* allow_materialized */ true,
            /* no_squash */ already_squashed,
            /* no_destination */ false,
            /* async_insert */ async_insert);

        block_io = interpreter.execute();

        /// The nested INSERT is written after the source table of the outer one, so its sinks check before any data flows.
        if (check_preconditions_on_start)
        {
            for (const auto & processor : block_io.pipeline.getProcessors())
            {
                if (auto * sink = dynamic_cast<SinkToStorage *>(processor.get()))
                    sink->setCheckPreconditionsOnStart(true);
            }
        }

        executor = std::make_unique<PushingPipelineExecutor>(block_io.pipeline);
        executor->start();
    }

    void consume(Chunk & chunk) override
    {
        if (chunk.getNumRows() == 0)
            return;

        auto block = getHeader().cloneWithColumns(chunk.getColumns());

        Block insert_block;
        for (const auto & col : insert_header)
            insert_block.insert(block.getByName(col.name));

        Chunk insert_chunk(insert_block.getColumns(), insert_block.rows());
        insert_chunk.setChunkInfos(chunk.getChunkInfos().clone());

        /// The nested INSERT re-anchors the deduplication info to its own chunks (its squashing and
        /// `AddDeduplicationInfoTransform` call `updateOriginalBlock`). When this sink is fed by a
        /// dependent materialized view whose inner query changed the number of rows, those chunks
        /// no longer match the rows the info's offsets describe, and computing a data hash after
        /// that re-anchoring would read out of the block's bounds. Cache the hashes now, while the
        /// info is still consistent.
        if (auto deduplication_info = insert_chunk.getChunkInfos().get<DeduplicationInfo>())
            deduplication_info->cacheDataHashes(data_hash_cache);

        executor->push(std::move(insert_chunk));
    }

    void onFinish() override
    {
        executor->finish();
        executor.reset();

        block_io.onFinish();
        block_io = {};
    }

    void onPipelineFinished() override
    {
        /// Stopped by `timeout_overflow_mode = 'break'`: the nested INSERT finishes as if the input had ended.
        if (isCancelled() && stage != Stage::Exception && executor)
            onFinish();
    }

    void onException(std::exception_ptr) override
    {
        if (executor)
            executor->cancel();
        executor.reset();
        block_io.onException();
        block_io = {};
    }

private:
    StorageAlias & storage;
    Block insert_header;
    bool async_insert;
    bool check_preconditions_on_start = false;
    BlockIO block_io;
    std::unique_ptr<PushingPipelineExecutor> executor;
    /// Memoizes the deduplication data hashes across the sibling chunks of one source block, so a
    /// row-count-changing view fanned out into many chunks does not re-hash the source per chunk.
    DeduplicationInfo::DataHashCache data_hash_cache;
};

void StorageAlias::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /*storage_snapshot*/,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    /// Any grant on the target implies `SHOW_TABLES` on it, so this denies a user with no access to the target before
    /// the lookup, which could otherwise tell them whether the target exists or fail to load its metadata.
    /// The column-level check below needs the target's metadata, so it is done once the target is known.
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::SHOW_TABLES});
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);

    /// Resolve subcolumns against the same target metadata snapshot the read below uses, so the
    /// authorized columns are exactly the ones that are read.
    if (column_names.empty())
        local_context->checkAccess(AccessType::SELECT, target_database, target_table);
    else
        local_context->checkAccess(
            AccessType::SELECT,
            target_database,
            target_table,
            target_metadata->getColumns().getColumnNamesForSelectAccessCheck(
                column_names, local_context, StorageID(target_database, target_table)));

    auto lock = target_storage->lockForShare(
        local_context->getCurrentQueryId(),
        local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    auto target_snapshot = target_storage->getStorageSnapshot(target_metadata, local_context);

    target_storage->read(
        query_plan,
        column_names,
        target_snapshot,
        query_info,
        local_context,
        processed_stage,
        max_block_size,
        num_streams);

    query_plan.addStorageHolder(target_storage);
    query_plan.addTableLock(std::move(lock));
}

SinkToStoragePtr StorageAlias::write(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    ContextPtr local_context,
    bool async_insert)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::INSERT});
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);

    /// Use AliasSink which executes full INSERT pipeline on target
    /// Therefore it will trigger the MV on the target
    return std::make_shared<AliasSink>(*this, local_context, target_metadata, async_insert);
}

void StorageAlias::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /*local_context*/) const
{
    /// `InterpreterAlterQuery` checks the grants (`SELECT` on the table or its columns, its row policy) on the name in the query,
    /// which is the alias, not the target. The refusal does not need the user, so it also holds on the hosts of `ON CLUSTER`.
    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::MODIFY_SETTING && !StorageFactory::instance().getExportAccessOfAnyEngine(command.settings_changes).empty())
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Changing the settings that send the data of a table elsewhere through an alias is not supported. "
                "Execute the ALTER directly on the target table: {}.{}",
                backQuoteIfNeed(target_database),
                backQuoteIfNeed(target_table));
        }

        if (command.type == AlterCommand::MODIFY_SAMPLE_BY)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Changing the sampling key through an alias is not supported. Execute the ALTER directly on the target table: {}.{}",
                backQuoteIfNeed(target_database),
                backQuoteIfNeed(target_table));
        }
    }

    /// The target checks the commands in `alter`, under its lock.
}

void StorageAlias::alter(
    const AlterCommands & params,
    ContextPtr local_context,
    AlterLockHolder & /*table_lock_holder*/,
    DDLGuardPtr & ddl_guard)
{
    forwardAlter(params, local_context, ddl_guard, {});
}

void StorageAlias::forwardAlter(
    const AlterCommands & params, ContextPtr local_context, DDLGuardPtr & ddl_guard, std::vector<StorageID> aliases)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::ALTER});

    /// Read under the alias guard: a concurrent RENAME of the alias can change it after the release.
    auto alias_id = getStorageID();
    aliases.push_back(alias_id);

    /// The forwarded ALTER writes the target's metadata, so guard the target, not the alias.
    /// Release the alias guard first to avoid stalling against a RENAME/EXCHANGE that locks both
    /// names. The alias stays alive: the share lock from InterpreterAlterQuery blocks DROP.
    ddl_guard.reset();
    auto target_ddl_guard = DatabaseCatalog::instance().getDDLGuardForStorage(
        target_storage, local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    /// ALTER through alias on a table in a Replicated database is not supported when the alias
    /// and target are in different databases, because the DDL worker path is bypassed and the
    /// metadata change would not be replicated. Check under the target's guard, so a concurrent
    /// RENAME cannot move the target into a Replicated database after the check.
    auto target_storage_id = target_storage->getStorageID();
    if (alias_id.database_name != target_storage_id.database_name)
    {
        auto target_db = DatabaseCatalog::instance().tryGetDatabase(target_storage_id.database_name);
        if (target_db && target_db->getEngineName() == "Replicated")
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "ALTER through alias is not supported when the target table is in a different Replicated database. "
                "Execute the ALTER directly on the target table: {}",
                target_storage_id.getNameForLogs());
        }
    }

    auto target_alter_lock = target_storage->lockForAlter(local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    /// The query cached the target's metadata before this lock, a concurrent ALTER of the target may have changed it since.
    if (auto metadata_cache = local_context->getQueryMetadataCache())
        metadata_cache->clear();

    /// The commands were validated and prepared before this lock. Validate them again against the locked target without
    /// what `prepare` derived (the skips of `IF [NOT] EXISTS`, the merged type of `ADD ENUM VALUES`, the resolved
    /// subcolumns), then prepare again.
    AlterCommands commands = params;
    for (auto & command : commands)
    {
        command.ignore = false;
        if (command.add_enum_values)
            command.data_type = nullptr;
        /// `prepare` splits a `MODIFY COLUMN` of a subcolumn into the column in storage and the subcolumn,
        /// so `validate` would take it for a command on the whole column.
        if (!command.subcolumn_name.empty())
        {
            command.column_name = command.column_name + "." + command.subcolumn_name;
            command.subcolumn_name.clear();
        }
    }
    commands.validate(target_storage, local_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ true);
    commands.prepare(*target_metadata);
    /// The row policies of the aliases were checked against the commands as prepared before this lock.
    for (const auto & id : aliases)
        checkRowPoliciesBeforeAlter(id, target_metadata->getColumns(), commands, local_context);
    target_storage->checkAlterIsPossible(commands, local_context);
    if (auto * inner_alias = target_storage->as<StorageAlias>())
        inner_alias->forwardAlter(commands, local_context, target_ddl_guard, std::move(aliases));
    else
        target_storage->alter(commands, local_context, target_alter_lock, target_ddl_guard);
}

void StorageAlias::truncate(
    const ASTPtr & query,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    ContextPtr local_context,
    TableExclusiveLockHolder & /*table_lock_holder*/)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::TRUNCATE});

    /// Dropping an alias leaves the target intact, but truncating it must pass the target's drop check.
    target_storage->checkTableCanBeDropped(local_context);

    /// The target is what executes the truncate, so it carries the lock its own engine needs, and the
    /// caller's holder is the alias's, not the target's. A MergeTree removes its data under its own
    /// locks; every other engine needs its readers excluded while its data goes away.
    TableExclusiveLockHolder target_excl_lock;
    TableLockHolder target_shared_lock;
    if (resolveLazyStandIn(target_storage)->isMergeTree())
        target_shared_lock = target_storage->lockForShare(
            local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    else
        target_excl_lock = target_storage->lockExclusively(
            local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);
    target_storage->truncate(query, target_metadata, local_context, target_excl_lock);
}

bool StorageAlias::optimize(
    const ASTPtr & query,
    const StorageMetadataPtr & metadata_snapshot,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::OPTIMIZE});
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);
    if (deduplicate)
    {
        const auto & columns = target_metadata->getColumns();
        local_context->checkAccess(
            AccessType::SELECT,
            target_database,
            target_table,
            columns.getColumnNamesForSelectAccessCheck(
                deduplicate_by_columns.empty() ? columns.getNamesOfPhysical() : deduplicate_by_columns,
                local_context,
                StorageID(target_database, target_table)));
    }

    /// `deduplicate_by_columns` were resolved against `metadata_snapshot`, read before the target was resolved again here.
    if (deduplicate && !deduplicate_by_columns.empty() && metadata_snapshot
        && metadata_snapshot->getColumns().getNamesOfPhysical() != target_metadata->getColumns().getNamesOfPhysical())
    {
        constexpr auto message = "Cannot OPTIMIZE table: {}";
        constexpr auto reason = "The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running";
        LOG_INFO(getLogger("StorageAlias"), message, reason);

        if (local_context->getSettingsRef()[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, reason);

        return false;
    }

    return target_storage->optimize(query, target_metadata, partition, final, deduplicate,
                                    deduplicate_by_columns, cleanup, local_context);
}

StoragePtr StorageAlias::getTargetTableForPartitionCommands(const PartitionCommands & commands, const ContextPtr & local_context) const
{
    /// `InterpreterAlterQuery` checks the commands' grants on the alias. On the target, `ALTER` covers them, except
    /// `INSERT` for the commands that add or fetch parts.
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::ALTER});
    const bool adds_parts = std::ranges::any_of(commands, [](const PartitionCommand & command)
    {
        return command.type == PartitionCommand::ATTACH_PARTITION || command.type == PartitionCommand::REPLACE_PARTITION
            || command.type == PartitionCommand::FETCH_PARTITION;
    });
    if (adds_parts)
        local_context->checkAccess(AccessType::INSERT, target_database, target_table);
    return target_storage;
}

Pipe StorageAlias::alterPartition(
    const StorageMetadataPtr &,
    const PartitionCommands & commands,
    ContextPtr local_context)
{
    auto target_storage = getTargetTableForPartitionCommands(commands, local_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);
    return target_storage->alterPartition(target_metadata, commands, local_context);
}

void StorageAlias::checkAlterPartitionIsPossible(
    const PartitionCommands & commands,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const Settings & settings,
    ContextPtr local_context) const
{
    auto target_storage = getTargetTableForPartitionCommands(commands, local_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);
    target_storage->checkAlterPartitionIsPossible(commands, target_metadata, settings, local_context);
}

void StorageAlias::mutate(const MutationCommands & commands, ContextPtr local_context)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::ALTER});
    target_storage->mutate(commands, local_context);
}

QueryPipeline StorageAlias::updateLightweight(const MutationCommands & commands, ContextPtr local_context)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::ALTER});
    auto lock = target_storage->lockForShare(
        local_context->getInitialQueryId(),
        local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    auto pipeline = target_storage->updateLightweight(commands, local_context);

    /// The caller locks the alias, not the target, so the target needs its own share lock held
    /// until the pipeline has committed the patch part.
    QueryPlanResourceHolder target_resources;
    target_resources.storage_holders.emplace_back(target_storage);
    target_resources.table_locks.emplace_back(std::move(lock));
    pipeline.addResources(std::move(target_resources));

    return pipeline;
}

bool StorageAlias::hasUniqueKey() const
{
    /// A lazily loaded target reports no keys until it is loaded.
    auto target = tryGetTargetTable();
    return target && resolveStorageProxyLoading(target)->hasUniqueKey();
}

void StorageAlias::deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr local_context)
{
    auto target_storage = getTargetTable(TargetAccess{local_context, AccessType::ALTER});
    /// The caller refused a Replicated database for the alias's own database, not for the target's.
    if (DatabaseCatalog::instance().getDatabase(target_storage->getStorageID().database_name)->shouldReplicateQuery(local_context, query_ptr))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "DELETE on UNIQUE KEY tables is not supported inside a Replicated database");

    /// The caller locks the alias, not the target. A lazy target is locked both as the catalog holds it and as loaded.
    const auto & settings = local_context->getSettingsRef();
    auto lock = target_storage->lockForShare(local_context->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
    auto loaded_target = resolveStorageProxyLoading(target_storage);
    auto loaded_lock = loaded_target->lockForShare(local_context->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);

    loaded_target->deleteByUniqueKey(query_ptr, local_context);
}

CancellationCode StorageAlias::killMutation(const String & mutation_id)
{
    return getTargetTable()->killMutation(mutation_id);
}

void StorageAlias::waitForMutation(const String & mutation_id, bool wait_for_another_mutation)
{
    getTargetTable()->waitForMutation(mutation_id, wait_for_another_mutation);
}

void StorageAlias::setMutationCSN(const String & mutation_id, UInt64 csn)
{
    getTargetTable()->setMutationCSN(mutation_id, csn);
}

namespace
{

/// Holds the resolved target StoragePtr alongside its task list
struct AliasCheckTasks : IStorage::DataValidationTasksBase
{
    StoragePtr target;
    IStorage::DataValidationTasksPtr inner;

    AliasCheckTasks(StoragePtr target_, IStorage::DataValidationTasksPtr inner_)
        : target(std::move(target_)), inner(std::move(inner_))
    {
        chassert(inner);
    }

    [[nodiscard]] size_t size() const override { return inner->size(); }
};

}

IStorage::DataValidationTasksPtr StorageAlias::getCheckTaskList(const CheckTaskFilter & filter, ContextPtr query_context)
{
    auto target = getTargetTable(TargetAccess{query_context, AccessType::CHECK});
    auto inner = target->getCheckTaskList(filter, query_context);
    return std::make_shared<AliasCheckTasks>(std::move(target), std::move(inner));
}

std::optional<CheckResult> StorageAlias::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto * tasks = assert_cast<AliasCheckTasks *>(check_task_list.get());
    return tasks->target->checkDataNext(tasks->inner);
}

bool StorageAlias::isTargetInExternalDatabase() const
{
    /// A definition may name an empty database, which `tryGetDatabase` does not accept.
    if (target_database.empty())
        return false;
    auto database = DatabaseCatalog::instance().tryGetDatabase(target_database);
    return database && database->isExternal() && database->ownsTables();
}

CancellationCode StorageAlias::killPartMoveToShard(const UUID & task_uuid)
{
    return getTargetTable()->killPartMoveToShard(task_uuid);
}

void StorageAlias::updateExternalDynamicMetadataIfExists(ContextPtr local_context)
{
    resolveStorageProxyLoading(getTargetTable(local_context))->updateExternalDynamicMetadataIfExists(local_context);
}

std::optional<QueryPipeline> StorageAlias::distributedWrite(const ASTInsertQuery & query, ContextPtr local_context)
{
    /// The target checks its own views, not the views of this alias.
    if (local_context->getSettingsRef()[Setting::parallel_distributed_insert_select] == PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL
        && !DatabaseCatalog::instance().getDependentViews(getStorageID()).empty())
        return {};

    return getTargetTable(TargetAccess{local_context, AccessType::INSERT})->distributedWrite(query, local_context);
}

StorageSnapshotPtr StorageAlias::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    /// Bind the target to a named local so that one owning pointer spans both calls, and hand it to the
    /// snapshot: getTargetTable resolves through DatabaseCatalog and returns a temporary, while our
    /// caller owns and share-locks this alias rather than the target the snapshot refers to.
    StoragePtr target = getTargetTable(query_context);
    auto snapshot = target->getStorageSnapshot(metadata_snapshot, query_context);
    return snapshot->withStorageHolder(std::move(target));
}

StorageSnapshotPtr StorageAlias::getStorageSnapshotWithoutData(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    StoragePtr target = getTargetTable(query_context);
    auto snapshot = target->getStorageSnapshotWithoutData(metadata_snapshot, query_context);
    return snapshot->withStorageHolder(std::move(target));
}

bool StorageAlias::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    if (!storage_snapshot)
        return false;

    bool has_select_access = false;
    for (const auto & column : storage_snapshot->metadata->getColumns())
    {
        if (isTargetTableGranted(query_context, AccessType::SELECT, column.name))
        {
            has_select_access = true;
            break;
        }
    }

    if (!has_select_access)
        return false;

    /// Ask the storage the snapshot was taken from instead of resolving the target again: a storage
    /// can only interpret its own snapshot, and the target may have been replaced in between, e.g.
    /// the proxy of a lazily loaded table by the loaded table.
    const IStorage & target = storage_snapshot->storage;
    if (&target == this)
        return false;
    return target.supportsTrivialCountOptimization(storage_snapshot, query_context);
}

/// The delegation below re-enters this method on an Alias target, so each hop asks for its own declared
/// target and the conjunction of those answers is the whole chain.
std::optional<UInt64> StorageAlias::totalRows(ContextPtr query_context) const
{
    if (!isDeclaredTargetGranted(query_context, AccessType::SHOW_TABLES, {}))
        return {};

    auto target = tryGetTargetTable(query_context);
    return target ? target->totalRows(query_context) : std::optional<UInt64>{};
}

std::optional<UInt64> StorageAlias::totalBytes(ContextPtr query_context) const
{
    if (!isDeclaredTargetGranted(query_context, AccessType::SHOW_TABLES, {}))
        return {};

    auto target = tryGetTargetTable(query_context);
    return target ? target->totalBytes(query_context) : std::optional<UInt64>{};
}

void StorageAlias::rename(const String & /* new_path_to_table_data */, const StorageID & new_table_id)
{
    // Only rename the alias itself, not the target table
    renameInMemory(new_table_id);
}

QueryProcessingStage::Enum StorageAlias::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr & /* storage_snapshot */,
    SelectQueryInfo & query_info) const
{
    auto target_storage = getTargetTable(local_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr(local_context, false);
    auto target_snapshot = target_storage->getStorageSnapshot(target_metadata, local_context);
    return target_storage->getQueryProcessingStage(local_context, to_stage, target_snapshot, query_info);
}

void registerStorageAlias(StorageFactory & factory);
void registerStorageAlias(StorageFactory & factory)
{
    factory.registerStorage("Alias", [](const StorageFactory::Arguments & args)
    {
        // Supported syntaxes:
        //  CREATE TABLE t2 ENGINE = Alias(t)
        //  CREATE TABLE t2 ENGINE = Alias(db, t)
        //  CREATE TABLE t2 ENGINE = Alias('t')
        //  CREATE TABLE t2 ENGINE = Alias('db', 't')

        auto local_context = args.getLocalContext();

        String target_database;
        String target_table;

        if (args.engine_args.empty())
        {
            // Note: CREATE TABLE ... AS ... syntax is not supported
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Storage Alias requires target table name in ENGINE arguments. "
                "Use: ENGINE = Alias('table_name') or ENGINE = Alias('database', 'table_name').");
        }
        else if (args.engine_args.size() == 1)
        {
            // Syntax: ENGINE = Alias(table_name) or ENGINE = Alias(db.table_name)
            args.engine_args[0] = evaluateConstantExpressionOrIdentifierAsLiteral(args.engine_args[0], local_context);
            String table_arg = checkAndGetLiteralArgument<String>(args.engine_args[0], "table_name");

            auto dot_pos = table_arg.find('.');
            if (dot_pos != String::npos)
            {
                target_database = table_arg.substr(0, dot_pos);
                target_table = table_arg.substr(dot_pos + 1);
            }
            else
            {
                target_table = table_arg;
                target_database = args.table_id.database_name;
            }
        }
        else if (args.engine_args.size() == 2)
        {
            // Syntax: ENGINE = Alias(database_name, table_name)
            args.engine_args[0] = evaluateConstantExpressionOrIdentifierAsLiteral(args.engine_args[0], local_context);
            args.engine_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(args.engine_args[1], local_context);
            target_database = checkAndGetLiteralArgument<String>(args.engine_args[0], "database_name");
            target_table = checkAndGetLiteralArgument<String>(args.engine_args[1], "table_name");
        }
        else
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Storage Alias requires at most 2 arguments: database name and table name");
        }

        // Storage Alias does not support explicit column definitions
        // Columns are always dynamically fetched from the target table
        // Only check a fresh definition, not a replay. A backup of an older server is stripped of them on restore.
        if (!args.columns.empty() && isFreshDefinition(args.mode))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Storage Alias does not support explicit column definitions");
        }

        if (!(isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax))
            local_context->checkAccess(AccessType::SHOW_COLUMNS, target_database, target_table);

        /// The restrictions below read the catalog, so they may only judge freshly supplied input:
        /// an already accepted definition must stay loadable, because a rejection while loading
        /// metadata fails the whole load rather than the one table. They run after the access check
        /// so that a caller without access to the target cannot learn its engine from the message.
        bool fresh_user_definition = isFreshDefinition(args.mode);
        if (fresh_user_definition)
        {
            StorageID target_id(target_database, target_table);
            if (args.table_id == target_id)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Alias table cannot refer to itself");

            auto target_storage = DatabaseCatalog::instance().tryGetTable(target_id, local_context);
            if (target_storage && target_storage->getName() == "Alias")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Alias table cannot refer to another Alias table");
        }

        return std::make_shared<StorageAlias>(
            args.table_id,
            local_context,
            target_database,
            target_table);
    },
    SecretArgumentsSpec{},
    {
        .supports_schema_inference = true,
        .stores_no_table_data = true,
    },
    Documentation{
        .description = R"DOCS_MD(
# Alias table engine

The `Alias` engine creates a proxy to another table. All read and write operations are forwarded to the target table, while the alias itself stores no data and only maintains a reference to the target table.

## Creating a Table {#creating-a-table}

```sql
CREATE TABLE [db_name.]alias_name
ENGINE = Alias(target_table)
```

Or with explicit database name:

```sql
CREATE TABLE [db_name.]alias_name
ENGINE = Alias(target_db, target_table)
```

<Note>
The `Alias` table does not support explicit column definitions. Columns are automatically inherited from the target table. This ensures that the alias always matches the target table's schema.
</Note>

## Engine Parameters {#engine-parameters}

- **`target_db (optional)`** — Name of the database containing the target table.
- **`target_table`** — Name of the target table.

<Note>
When `target_db` is omitted and `target_table` is not fully qualified (e.g., `Alias('my_table')`), the target is resolved to the same database as the alias itself, not the session's current database.
</Note>

## Supported Operations {#supported-operations}

The `Alias` table engine supports all major operations.
### Operations on Target Table {#operations-on-target}

These operations are proxied to the target table:

| Operation | Support | Description |
|-----------|---------|-------------|
| `SELECT` | ✅ | Read data from target table |
| `INSERT` | ✅ | Write data to target table |
| `INSERT SELECT` | ✅ | Batch insert into target table |
| `ALTER TABLE ADD COLUMN` | ✅ | Add columns to target table |
| `ALTER TABLE MODIFY SETTING` | ✅ | Modify target table settings |
| `ALTER TABLE PARTITION` | ✅ | Partition operations (DETACH/ATTACH/DROP) on target |
| `ALTER TABLE UPDATE` | ✅ | Update rows in target table (mutation) |
| `ALTER TABLE DELETE` | ✅ | Delete rows from target table (mutation) |
| `OPTIMIZE TABLE` | ✅ | Optimize target table (merge parts) |
| `TRUNCATE TABLE` | ✅ | Truncate target table |

### Operations on Alias Itself {#operations-on-alias}

These operations only affect the alias, **not** the target table:

| Operation | Support | Description |
|-----------|---------|-------------|
| `DROP TABLE` | ✅ | Drop the alias only, target table remains unchanged |
| `RENAME TABLE` | ✅ | Rename the alias only, target table remains unchanged |

## Usage Examples {#usage-examples}

### Basic Alias Creation {#basic-alias-creation}

Create a simple alias in the same database:

```sql
-- Create source table
CREATE TABLE source_data (
    id UInt32,
    name String,
    value Float64
) ENGINE = MergeTree
ORDER BY id;

-- Insert some data
INSERT INTO source_data VALUES (1, 'one', 10.1), (2, 'two', 20.2);

-- Create alias
CREATE TABLE data_alias ENGINE = Alias('source_data');

-- Query through alias
SELECT * FROM data_alias;
```

```text
┌─id─┬─name─┬─value─┐
│  1 │ one  │  10.1 │
│  2 │ two  │  20.2 │
└────┴──────┴───────┘
```

### Cross-Database Alias {#cross-database-alias}

Create an alias pointing to a table in a different database:

```sql
-- Create databases
CREATE DATABASE db1;
CREATE DATABASE db2;

-- Create source table in db1
CREATE TABLE db1.events (
    timestamp DateTime,
    event_type String,
    user_id UInt32
) ENGINE = MergeTree
ORDER BY timestamp;

-- Create alias in db2 pointing to db1.events
CREATE TABLE db2.events_alias ENGINE = Alias('db1', 'events');

-- Or using database.table format
CREATE TABLE db2.events_alias2 ENGINE = Alias('db1.events');

-- Both aliases work identically
INSERT INTO db2.events_alias VALUES (now(), 'click', 100);
SELECT * FROM db2.events_alias2;
```

### Write Operations Through Alias {#write-operations}

All write operations are forwarded to the target table:

```sql
CREATE TABLE metrics (
    ts DateTime,
    metric_name String,
    value Float64
) ENGINE = MergeTree
ORDER BY ts;

CREATE TABLE metrics_alias ENGINE = Alias('metrics');

-- Insert through alias
INSERT INTO metrics_alias VALUES
    (now(), 'cpu_usage', 45.2),
    (now(), 'memory_usage', 78.5);

-- Insert with SELECT
INSERT INTO metrics_alias
SELECT now(), 'disk_usage', number * 10
FROM system.numbers
LIMIT 5;

-- Verify data is in the target table
SELECT count() FROM metrics;  -- Returns 7
SELECT count() FROM metrics_alias;  -- Returns 7
```

### Schema Modification {#schema-modification}

Alter operations modify the target table schema:

```sql
CREATE TABLE users (
    id UInt32,
    name String
) ENGINE = MergeTree
ORDER BY id;

CREATE TABLE users_alias ENGINE = Alias('users');

-- Add column through alias
ALTER TABLE users_alias ADD COLUMN email String DEFAULT '';

-- Column is added to target table
DESCRIBE users;
```

```text
┌─name──┬─type───┬─default_type─┬─default_expression─┐
│ id    │ UInt32 │              │                    │
│ name  │ String │              │                    │
│ email │ String │ DEFAULT      │ ''                 │
└───────┴────────┴──────────────┴────────────────────┘
```

### Data Mutations {#data-mutations}

UPDATE and DELETE operations are supported:

```sql
CREATE TABLE products (
    id UInt32,
    name String,
    price Float64,
    status String DEFAULT 'active'
) ENGINE = MergeTree
ORDER BY id;

CREATE TABLE products_alias ENGINE = Alias('products');

INSERT INTO products_alias VALUES
    (1, 'item_one', 100.0, 'active'),
    (2, 'item_two', 200.0, 'active'),
    (3, 'item_three', 300.0, 'inactive');

-- Update through alias
ALTER TABLE products_alias UPDATE price = price * 1.1 WHERE status = 'active';

-- Delete through alias
ALTER TABLE products_alias DELETE WHERE status = 'inactive';

-- Changes are applied to target table
SELECT * FROM products ORDER BY id;
```

```text
┌─id─┬─name─────┬─price─┬─status─┐
│  1 │ item_one │ 110.0 │ active │
│  2 │ item_two │ 220.0 │ active │
└────┴──────────┴───────┴────────┘
```

### Partition Operations {#partition-operations}

For partitioned tables, partition operations are forwarded:

```sql
CREATE TABLE logs (
    date Date,
    level String,
    message String
) ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY date;

CREATE TABLE logs_alias ENGINE = Alias('logs');

INSERT INTO logs_alias VALUES
    ('2024-01-15', 'INFO', 'message1'),
    ('2024-02-15', 'ERROR', 'message2'),
    ('2024-03-15', 'INFO', 'message3');

-- Detach partition through alias
ALTER TABLE logs_alias DETACH PARTITION '202402';

SELECT count() FROM logs_alias;  -- Returns 2 (partition 202402 detached)

-- Attach partition back
ALTER TABLE logs_alias ATTACH PARTITION '202402';

SELECT count() FROM logs_alias;  -- Returns 3
```

### Table Optimization {#table-optimization}

Optimize operations merge parts in the target table:

```sql
CREATE TABLE events (
    id UInt32,
    data String
) ENGINE = MergeTree
ORDER BY id;

CREATE TABLE events_alias ENGINE = Alias('events');

-- Multiple inserts create multiple parts
INSERT INTO events_alias VALUES (1, 'data1');
INSERT INTO events_alias VALUES (2, 'data2');
INSERT INTO events_alias VALUES (3, 'data3');

-- Check parts count
SELECT count() FROM system.parts
WHERE database = currentDatabase()
AND table = 'events'
AND active;

-- Optimize through alias
OPTIMIZE TABLE events_alias FINAL;

-- Parts are merged in target table
SELECT count() FROM system.parts
WHERE database = currentDatabase()
AND table = 'events'
AND active;  -- Returns 1
```

### Alias Management {#alias-management}

Aliases can be renamed or dropped independently:

```sql
CREATE TABLE important_data (
    id UInt32,
    value String
) ENGINE = MergeTree
ORDER BY id;

INSERT INTO important_data VALUES (1, 'critical'), (2, 'important');

CREATE TABLE old_alias ENGINE = Alias('important_data');

-- Rename alias (target table unchanged)
RENAME TABLE old_alias TO new_alias;

-- Create another alias to same table
CREATE TABLE another_alias ENGINE = Alias('important_data');

-- Drop one alias (target table and other aliases unchanged)
DROP TABLE new_alias;

SELECT * FROM another_alias;  -- Still works
SELECT count() FROM important_data;  -- Data intact, returns 2
```
)DOCS_MD",
        .syntax = "ENGINE = Alias([target_db, ]target_table)"});
}

}

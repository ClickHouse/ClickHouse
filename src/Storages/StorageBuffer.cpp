#include <Storages/StorageBuffer.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerJoinTree.h>
#include <Planner/Utils.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Transforms/ReverseTransform.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnDefault.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageValues.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Storages/IStorage.h>
#include <Storages/VirtualColumnsDescription.h>
#include <base/getThreadId.h>
#include <base/range.h>
#include <Columns/IColumn.h>
#include <Common/checkStackSize.h>
#include <Common/CurrentMetrics.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/MemoryTracker.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadPool.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Common/VectorWithMemoryTracking.h>


namespace ProfileEvents
{
    extern const Event StorageBufferFlush;
    extern const Event StorageBufferErrorOnFlush;
    extern const Event StorageBufferPassedAllMinThresholds;
    extern const Event StorageBufferPassedTimeMaxThreshold;
    extern const Event StorageBufferPassedRowsMaxThreshold;
    extern const Event StorageBufferPassedBytesMaxThreshold;
    extern const Event StorageBufferPassedTimeFlushThreshold;
    extern const Event StorageBufferPassedRowsFlushThreshold;
    extern const Event StorageBufferPassedBytesFlushThreshold;
    extern const Event StorageBufferLayerLockReadersWaitMilliseconds;
    extern const Event StorageBufferLayerLockWritersWaitMilliseconds;
}

namespace CurrentMetrics
{
    extern const Metric StorageBufferRows;
    extern const Metric StorageBufferBytes;
    extern const Metric StorageBufferFlushThreads;
    extern const Metric StorageBufferFlushThreadsActive;
    extern const Metric StorageBufferFlushThreadsScheduled;
}


namespace DB
{
namespace Setting
{
    extern const SettingsBool analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsUInt64 readonly;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int INFINITE_LOOP;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
}

std::unique_lock<std::mutex> StorageBuffer::Buffer::lockForReading() const
{
    return lockImpl(/* read= */true);
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::lockForWriting() const
{
    return lockImpl(/* read= */false);
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::tryLock() const
{
    std::unique_lock lock(mutex, std::try_to_lock);
    return lock;
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::lockImpl(bool read) const
{
    std::unique_lock lock(mutex, std::defer_lock);

    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    lock.lock();
    UInt64 elapsed = watch.elapsedMilliseconds();

    if (read)
        ProfileEvents::increment(ProfileEvents::StorageBufferLayerLockReadersWaitMilliseconds, elapsed);
    else
        ProfileEvents::increment(ProfileEvents::StorageBufferLayerLockWritersWaitMilliseconds, elapsed);

    return lock;
}


StoragePtr StorageBuffer::getDestinationTable() const
{
    if (!destination_id)
        return {};

    auto destination = DatabaseCatalog::instance().tryGetTable(destination_id, getContext());
    if (destination.get() == this)
        throw Exception(ErrorCodes::INFINITE_LOOP, "Destination table is myself. Will lead to infinite loop.");

    return destination;
}


std::string StorageBuffer::Thresholds::toString() const
{
    return fmt::format("time={}, rows={}, bytes={}", time, rows, bytes);
}

StorageBuffer::StorageBuffer(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_,
    size_t num_shards_,
    const Thresholds & min_thresholds_,
    const Thresholds & max_thresholds_,
    const Thresholds & flush_thresholds_,
    const StorageID & destination_id_,
    bool allow_materialized_)
    : IStorage(table_id_)
    , WithContext(context_->getBufferContext())
    , num_shards(num_shards_)
    , buffers(num_shards_)
    , min_thresholds(min_thresholds_)
    , max_thresholds(max_thresholds_)
    , flush_thresholds(flush_thresholds_)
    , destination_id(destination_id_)
    , allow_materialized(allow_materialized_)
    , log(getLogger("StorageBuffer (" + table_id_.getFullTableName() + ")"))
    , bg_pool(getContext()->getBufferFlushSchedulePool())
{
    StorageInMemoryMetadata storage_metadata;
    /// Columns are always resolved by `registerStorageBuffer` under the user's context, so the
    /// destination's structure is never read here under the long-lived context this storage holds.
    storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (num_shards > 1)
    {
        flush_pool = std::make_unique<ThreadPool>(
            CurrentMetrics::StorageBufferFlushThreads, CurrentMetrics::StorageBufferFlushThreadsActive, CurrentMetrics::StorageBufferFlushThreadsScheduled,
            num_shards, 0, num_shards);
    }
    flush_handle = bg_pool->createTask(getStorageID(), log->name() + "/Bg", [this]{ backgroundFlush(); });

    LOG_TRACE(log, "Buffer(flush: ({}), min: ({}), max: ({}))", flush_thresholds.toString(), min_thresholds.toString(), max_thresholds.toString());
}

VirtualColumnsDescription StorageBuffer::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);
    return desc;
}

/// Reads from one buffer (from one block) under its mutex.
class BufferSource final : public ISource
{
    ColumnPtr fillVirtualColumn(const String & name, const DataTypePtr & type, size_t num_rows) const
    {
        if (name == "_table")
            return type->createColumnConst(num_rows, storage_id.getTableName())->convertToFullColumnIfConst();

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown virtual column: '{}'", name);
    }

public:
    BufferSource(
        const Names & column_names_,
        StorageBuffer::Buffer & buffer_,
        const StorageSnapshotPtr & storage_snapshot,
        const StorageID & storage_id_)
        : ISource(std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names_)))
        , buffer(buffer_)
        , storage_id(storage_id_)
        , metadata(storage_snapshot->metadata)
        , metadata_version(storage_snapshot->metadata->metadata_version) {}

    String getName() const override { return "Buffer"; }

protected:
    Chunk generate() override
    {
        Chunk res;

        if (has_been_read)
            return res;
        has_been_read = true;

        std::unique_lock lock(buffer.lockForReading());

        if (!buffer.data.rows() || buffer.metadata_version != metadata_version)
            return res;

        Columns columns;
        columns.reserve(getPort().getHeader().columns());
        for (const auto & packed : getPort().getHeader().getNamesAndTypes())
        {
            const auto & [name, type] = packed;

            if (metadata->isVirtualColumn(name))
                columns.push_back(fillVirtualColumn(name, type, buffer.data.rows()));
            else if (auto physical_column = tryGetColumnFromBlock(buffer.data, metadata->columns.getColumnOrSubcolumn(GetColumnsOptions::All, name)))
                columns.push_back(std::move(physical_column));
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column or subcolumn '{}' not found in Buffer table", name);
        }

        res.setColumns(std::move(columns), buffer.data.rows());
        return res;
    }

private:
    StorageBuffer::Buffer & buffer;
    StorageID storage_id;
    StorageMetadataPtr metadata;
    int32_t metadata_version;
    bool has_been_read = false;
};


QueryProcessingStage::Enum StorageBuffer::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr &,
    SelectQueryInfo & query_info) const
{
    if (auto destination = getDestinationTable())
    {
        /// `read` unites the destination with the buffers, so anything past `FetchColumns` has to be merged above both.
        const bool merged_above = to_stage > QueryProcessingStage::FetchColumns;
        if (merged_above)
            to_stage = QueryProcessingStage::WithMergeableState;

        const auto destination_metadata = destination->getInMemoryMetadataPtr(local_context, false);
        const auto stage = destination->getQueryProcessingStage(
            local_context, to_stage, destination->getStorageSnapshot(destination_metadata, local_context), query_info);
        return merged_above ? std::min(stage, QueryProcessingStage::WithMergeableState) : stage;
    }

    return QueryProcessingStage::FetchColumns;
}

bool StorageBuffer::isRemote() const
{
    auto destination = getDestinationTable();
    return destination && destination->isRemote();
}

bool StorageBuffer::readRequiresAnalyzedQuery() const
{
    auto destination = getDestinationTable();
    return destination && destination->readRequiresAnalyzedQuery();
}

namespace
{

/// The names a scope of an expression binds before the columns of the table: the arguments of a lambda, then its aliases.
struct ExpressionScope
{
    NameSet arguments;
    NameSet aliases;
};

/// The analyzer does not take the aliases of inner lambdas and subqueries into a scope. The alias of a lambda names a function.
void collectScopeAliases(const ASTPtr & ast, NameSet & aliases)
{
    const auto * function = ast->as<ASTFunction>();
    const bool is_lambda = function && function->name == "lambda";
    if (auto alias = ast->tryGetAlias(); !alias.empty() && !is_lambda)
        aliases.insert(std::move(alias));
    if (ast->as<ASTSubquery>() || is_lambda)
        return;
    for (const auto & child : ast->children)
        collectScopeAliases(child, aliases);
}

/// Collects every name an expression may resolve: the first part of each identifier and each alias.
void collectExpressionNames(const ASTPtr & ast, NameSet & names)
{
    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && !identifier->name_parts.empty())
        names.insert(identifier->name_parts.front());
    if (auto alias = ast->tryGetAlias(); !alias.empty())
        names.insert(std::move(alias));
    for (const auto & child : ast->children)
        collectExpressionNames(child, names);
}

/// Collects the identifiers of `ast` the analyzer reads from the table. One whose first part is a lambda argument, or an alias
/// of an expression that does not contain the identifier, is resolved through that argument or alias instead.
void collectColumnIdentifiers(
    const ASTPtr & ast, bool aliases_bind, std::vector<ExpressionScope> & scopes, Names & enclosing_aliases, NameSet & names)
{
    if (ast->as<ASTSubquery>())
        return;

    const String alias = ast->tryGetAlias();
    if (!alias.empty())
        enclosing_aliases.push_back(alias);

    const auto * function = ast->as<ASTFunction>();
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const String & first = identifier->name_parts.front();
        auto binds = [&](const ExpressionScope & scope)
        {
            return scope.arguments.contains(first)
                || (scope.aliases.contains(first) && std::ranges::find(enclosing_aliases, first) == enclosing_aliases.end());
        };
        if (IdentifierSemantic::getColumnName(*identifier) && std::ranges::none_of(scopes, binds))
            names.insert(identifier->name());
    }
    else if (function && function->name == "lambda")
    {
        ExpressionScope scope;
        for (auto & argument : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            scope.arguments.insert(std::move(argument));
        const auto & body = function->arguments->children[1];
        if (aliases_bind)
            collectScopeAliases(body, scope.aliases);
        scopes.push_back(std::move(scope));
        collectColumnIdentifiers(body, aliases_bind, scopes, enclosing_aliases, names);
        scopes.pop_back();
    }
    else
    {
        for (const auto & child : ast->children)
            collectColumnIdentifiers(child, aliases_bind, scopes, enclosing_aliases, names);
    }
    if (!alias.empty())
        enclosing_aliases.pop_back();
}

/// Collects what the default of `column_name`, a column the destination lacks, reads: the inputs the destination has
/// are read and converted (`read_columns`, `fill_inputs`), the physical ones it lacks are filled too (`fill_closure`).
/// A column a default must find in its input, one whose subcolumn it reads or a computed member of a `Nested` group it reads
/// by name, is filled before that default with the columns it reads (`fill_dependencies`): `columns_to_fill_first`, in order.
void collectDefaultInputs(
    const String & column_name,
    const StorageSnapshotPtr & our_snapshot,
    const StorageSnapshotPtr & destination_snapshot,
    Names & read_columns,
    NameSet & fill_inputs,
    Names & fill_closure,
    Names & columns_to_fill_first,
    std::unordered_map<String, Names> & fill_dependencies,
    NameSet & visited,
    bool allow_compound_nested_members,
    bool prefer_column_name_to_alias)
{
    checkStackSize();
    if (!visited.insert(column_name).second)
        return;

    const auto all_columns = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns();
    const auto physical_columns = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();

    auto column_default = our_snapshot->getDefault(column_name);
    if (!column_default)
        return;

    /// With `prefer_column_name_to_alias` the analyzer resolves a name through an alias only when no column has it.
    NameSet required_names;
    std::vector<ExpressionScope> scopes(1);
    if (!prefer_column_name_to_alias)
        collectScopeAliases(column_default->expression, scopes.back().aliases);
    Names enclosing_aliases;
    collectColumnIdentifiers(column_default->expression, !prefer_column_name_to_alias, scopes, enclosing_aliases, required_names);

    /// A dotted name can be a subcolumn in one table and a column in the other, so both must read the same column.
    auto is_physical_in_both = [&](const String & name)
    {
        auto ours = our_snapshot->tryGetColumn(physical_columns, name);
        auto theirs = destination_snapshot->tryGetColumn(physical_columns, name);
        return ours && theirs && ours->getNameInStorage() == theirs->getNameInStorage();
    };

    Names input_names;
    NameSet group_members;
    for (const auto & required_name : required_names)
    {
        if (required_name.contains('.') || our_snapshot->tryGetColumn(all_columns, required_name))
        {
            input_names.push_back(required_name);
            continue;
        }

        /// The analyzer reads a one-part name that is not a column as the `Nested` group of the arrays named `<name>.<member>`,
        /// where a compound `<member>` counts only with `analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested`.
        const String prefix = required_name + ".";
        for (const auto & column : our_snapshot->metadata->getColumns().getAllPhysical())
            if (column.name.starts_with(prefix) && isArray(column.type)
                && (allow_compound_nested_members || column.name.find('.', prefix.size()) == String::npos))
            {
                input_names.push_back(column.name);
                group_members.insert(column.name);
            }
    }

    for (const auto & input_name : input_names)
    {
        /// Not a column, e.g. the dictionary name of `dictGet`.
        auto input = our_snapshot->tryGetColumn(all_columns, input_name);
        if (!input)
            continue;

        const String storage_name = input->getNameInStorage();
        const bool read_subcolumn = destination_snapshot->storage.supportsSubcolumns() && is_physical_in_both(input_name);
        const String & read_name = read_subcolumn ? input_name : storage_name;
        if (is_physical_in_both(read_name))
        {
            if (std::ranges::find(read_columns, read_name) == read_columns.end())
                read_columns.push_back(read_name);
            fill_inputs.insert(read_name);
            continue;
        }

        /// An `ALIAS` or `EPHEMERAL` input is computed by the default expressions themselves.
        if (!visited.contains(storage_name) && our_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, storage_name))
            fill_closure.push_back(storage_name);
        fill_dependencies[column_name].push_back(storage_name);
        collectDefaultInputs(
            storage_name, our_snapshot, destination_snapshot, read_columns, fill_inputs, fill_closure, columns_to_fill_first,
            fill_dependencies, visited, allow_compound_nested_members, prefer_column_name_to_alias);
        const bool computed_group_member
            = group_members.contains(input_name) && our_snapshot->metadata->getColumns().hasDefault(storage_name);
        if ((input->isSubcolumn() || computed_group_member)
            && std::ranges::find(columns_to_fill_first, storage_name) == columns_to_fill_first.end())
            columns_to_fill_first.push_back(storage_name);
    }
}

}

void StorageBuffer::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    if (processed_stage > QueryProcessingStage::FetchColumns)
    {
        /** For query processing stages after FetchColumns, we do not allow using the same table more than once in the query.
          * For example: SELECT * FROM buffer t1 JOIN buffer t2 USING (column)
          * In that case, we will execute this query separately for the destination table and for the buffer, resulting in incorrect results.
          */
        const auto & current_storage_id = getStorageID();
        auto table_nodes = extractAllTableReferences(query_info.query_tree);
        size_t count_of_current_storage = 0;
        for (const auto & node : table_nodes)
        {
            const auto & table_node = node->as<TableNode &>();
            if (table_node.getStorageID().getFullNameNotQuoted() == current_storage_id.getFullNameNotQuoted())
            {
                count_of_current_storage++;
                if (count_of_current_storage > 1)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageBuffer over Distributed does not support using the same table more than once in the query");
            }
        }
    }

    const auto & metadata_snapshot = storage_snapshot->metadata;

    if (auto destination = getDestinationTable())
    {
        /// Any grant on the destination implies `SHOW_TABLES` on it, so this denies a user with no access to the
        /// destination before the refresh below, which could otherwise cost them remote I/O or show them its errors.
        /// The column-level check needs the destination's metadata, so it is done once the snapshot is taken.
        local_context->checkAccess(AccessType::SHOW_TABLES, destination->getStorageID());

        /// The analyzer refreshes only the `Buffer`, so a data lake destination would keep the snapshot of its last direct query.
        resolveStorageProxy(destination)->updateExternalDynamicMetadataIfExists(local_context);

        /// Resolve subcolumns against the destination's metadata snapshot, which the read below uses too.
        /// It may differ from the Buffer table's layout, so the same dotted identifier can resolve differently there.
        auto destination_metadata_snapshot = destination->getInMemoryMetadataPtr(local_context, false);
        local_context->checkAccess(
            AccessType::SELECT,
            destination->getStorageID(),
            destination_metadata_snapshot->getColumns().getColumnNamesForSelectAccessCheck(
                column_names, local_context, destination->getStorageID()));
        auto destination_lock
            = destination->lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

        auto destination_snapshot = destination->getStorageSnapshot(destination_metadata_snapshot, local_context);
        const auto get_columns_options = GetColumnsOptions(GetColumnsOptions::AllPhysicalAndAliases).withSubcolumns().withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
        auto destination_columns = destination_snapshot->getColumns(get_columns_options);
        auto our_columns = storage_snapshot->getColumns(get_columns_options);

        /** A requested column can be a dynamic subcolumn - a path inside a `JSON` or a `Dynamic` column.
          * Such subcolumns cannot be enumerated, so they are missing in the lists of columns above,
          * and have to be resolved by name in the corresponding storage snapshot.
          */
        auto get_column = [&](const StorageSnapshotPtr & snapshot, const NamesAndTypesList & columns, const String & column_name)
        {
            if (auto column = columns.tryGetByName(column_name))
                return column;
            return snapshot->tryGetColumn(get_columns_options, column_name);
        };

        auto get_our_column = [&](const String & column_name)
        {
            return get_column(storage_snapshot, our_columns, column_name);
        };

        auto get_destination_column = [&](const String & column_name)
        {
            return get_column(destination_snapshot, destination_columns, column_name);
        };

        const bool dst_has_same_structure = std::all_of(column_names.begin(), column_names.end(), [&](const String & column_name)
        {
            auto dest_column = get_destination_column(column_name);
            if (!dest_column)
                return false;
            auto our_column = get_our_column(column_name);
            return our_column && dest_column->type->equals(*our_column->type);
        });

        if (dst_has_same_structure)
        {
            /// The destination table has the same structure of the requested columns and we can simply read blocks from there.
            destination->read(
                query_plan, column_names, destination_snapshot, query_info,
                local_context, processed_stage, max_block_size, num_streams);
        }
        else
        {
            /// There is a struct mismatch and we need to convert read blocks from the destination table.
            Block header = metadata_snapshot->getSampleBlock();

            /// Dynamic subcolumns are not present in the sample block of the table - add the requested ones explicitly.
            for (const String & column_name : column_names)
            {
                if (header.has(column_name))
                    continue;
                if (auto our_column = get_our_column(column_name))
                    header.insert(ColumnWithTypeAndName(our_column->type, column_name));
            }

            Names columns_intersection = column_names;
            Block header_after_adding_defaults = header;
            for (const String & column_name : column_names)
            {
                auto dest_column = get_destination_column(column_name);
                if (!dest_column)
                {
                    LOG_WARNING(log, "Destination table {} doesn't have column {}. The default values are used.", destination_id.getNameForLogs(), backQuoteIfNeed(column_name));
                    std::erase(columns_intersection, column_name);
                    continue;
                }
                auto our_column = get_our_column(column_name);
                if (our_column && !dest_column->type->equals(*our_column->type))
                {
                    LOG_WARNING(log, "Destination table {} has different type of column {} ({} != {}). Data from destination table are converted.", destination_id.getNameForLogs(), backQuoteIfNeed(column_name), dest_column->type->getName(), our_column->type->getName());
                    header_after_adding_defaults.getByName(column_name) = ColumnWithTypeAndName(dest_column->type, column_name);
                }
            }

            /// A subcolumn of a column the destination lacks is taken from that column once it is filled.
            auto get_column_to_fill = [&](const String & column_name)
            {
                auto our_column = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), column_name);
                if (our_column && our_column->isSubcolumn() && !get_destination_column(our_column->getNameInStorage())
                    && isSubcolumnOfDefaultValue(*our_column))
                    return NameAndTypePair(our_column->getNameInStorage(), our_column->getTypeInStorage());
                return NameAndTypePair(column_name, header.getByName(column_name).type);
            };

            /// Filling a column the destination lacks reads the inputs of its default, the sizes of its `Nested` group or the row count.
            NameSet fill_inputs;
            NameSet fill_support;
            Names fill_closure;
            Names columns_to_fill_first;
            std::unordered_map<String, Names> fill_dependencies;
            String row_count_column;
            if (processed_stage <= QueryProcessingStage::FetchColumns && !destination->isRemote())
            {
                NameSet visited;
                Names columns_to_fill;
                const bool allow_compound_nested_members
                    = local_context->getSettingsRef()[Setting::analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested];
                const bool prefer_column_name_to_alias = local_context->getSettingsRef()[Setting::prefer_column_name_to_alias];
                for (const String & column_name : column_names)
                {
                    if (get_destination_column(column_name))
                        continue;
                    auto column_to_fill = get_column_to_fill(column_name).name;
                    collectDefaultInputs(
                        column_to_fill, storage_snapshot, destination_snapshot, columns_intersection, fill_inputs, fill_closure,
                        columns_to_fill_first, fill_dependencies, visited, allow_compound_nested_members,
                        prefer_column_name_to_alias);
                    columns_to_fill.push_back(std::move(column_to_fill));
                }
                columns_to_fill.insert(columns_to_fill.end(), fill_closure.begin(), fill_closure.end());
                fill_support = fill_inputs;

                /// A destination column read only for the sizes of a `Nested` group is the smallest one the user may read,
                /// preferably one that needs no conversion.
                auto smallest_readable_column = [&](const NamesAndTypesList & columns, const NamesAndTypesList & columns_to_convert)
                {
                    const auto readable = checkAccessRights(destination, destination->getStorageID(), destination_snapshot, Names{}, local_context);
                    for (const auto * candidates : {&columns, &columns_to_convert})
                    {
                        NamesAndTypesList readable_columns;
                        for (const auto & column : *candidates)
                            if (readable.contains(column.name))
                                readable_columns.push_back(column);
                        if (!readable_columns.empty())
                            return ExpressionActions::getSmallestColumn(readable_columns).name;
                    }
                    return ExpressionActions::getSmallestColumn(columns.empty() ? columns_to_convert : columns).name;
                };

                /// A missing `Nested` member gets the sizes of a member of its group that is an array in the Buffer and that the
                /// destination has, converted to the Buffer type unless the destination stores it as an array too.
                for (const String & name : columns_to_fill)
                {
                    const auto group = Nested::extractTableName(name);
                    auto our_column = storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, name);
                    if (group == name || !our_column || !isArray(our_column->type) || metadata_snapshot->getColumns().hasDefault(name))
                        continue;

                    NamesAndTypesList group_arrays;
                    NamesAndTypesList group_arrays_to_convert;
                    for (const auto & column : destination_metadata_snapshot->getColumns().getAllPhysical())
                    {
                        auto our_member = storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, column.name);
                        if (Nested::extractTableName(column.name) == group && our_member && isArray(our_member->type))
                            (isArray(column.type) ? group_arrays : group_arrays_to_convert).push_back(column);
                    }
                    if (group_arrays.empty() && group_arrays_to_convert.empty())
                        continue;

                    Names candidates = group_arrays.getNames();
                    std::ranges::copy(group_arrays_to_convert.getNames(), std::back_inserter(candidates));
                    auto read_array = std::ranges::find_first_of(columns_intersection, candidates);
                    String size_source = read_array != columns_intersection.end()
                        ? *read_array : smallest_readable_column(group_arrays, group_arrays_to_convert);
                    if (read_array == columns_intersection.end())
                        columns_intersection.push_back(size_source);
                    if (group_arrays_to_convert.contains(size_source))
                        fill_inputs.insert(size_source);
                    fill_support.insert(std::move(size_source));
                }

                /// The fill reads these destination columns for their values, so they need the grant a selected column needs.
                if (!fill_support.empty())
                {
                    Names fill_support_names(fill_support.begin(), fill_support.end());
                    std::ranges::sort(fill_support_names);
                    local_context->checkAccess(
                        AccessType::SELECT,
                        destination->getStorageID(),
                        destination_metadata_snapshot->getColumns().getColumnNamesForSelectAccessCheck(
                            fill_support_names, local_context, destination->getStorageID()));
                }

                /// The row count is read from the column `count()` would read.
                if (columns_intersection.empty())
                {
                    const auto readable = checkAccessRights(destination, destination->getStorageID(), destination_snapshot, Names{}, local_context);
                    row_count_column = chooseSmallestColumnToReadFromStorage(destination, destination_snapshot, readable, local_context).name;
                    columns_intersection.push_back(row_count_column);
                }
            }

            if (columns_intersection.empty())
            {
                LOG_WARNING(log, "Destination table {} has no common columns with block in buffer. Block of data is skipped.", destination_id.getNameForLogs());
            }
            else
            {
                auto src_table_query_info = query_info;
                ActionsDAG converting_dag;
                if (src_table_query_info.prewhere_info || src_table_query_info.row_level_filter)
                {
                    converting_dag = ActionsDAG::makeConvertingActions(
                        header_after_adding_defaults.getColumnsWithTypeAndName(),
                        header.getColumnsWithTypeAndName(),
                        ActionsDAG::MatchColumnsMode::Name,
                        local_context);
                }

                /// The prefix converts the whole sample block, but the filter runs inside the
                /// destination read, where only its own columns are known to have the declared
                /// types. Keep just the filter's outputs; the rest converts after the read as usual.
                /// Only the predicate is converted: an output that merely passes a destination
                /// column through must keep the type the destination will actually produce.
                auto merge_converting_prefix = [&](ActionsDAG filter_dag, String & filter_column_name, bool & remove_filter_column)
                {
                    /// A bare predicate ("USING f", "PREWHERE f") is the very node it carries as data,
                    /// so one name would have to hold both types at once. An alias separates the two
                    /// roles; a computed predicate is already distinct and needs nothing.
                    const auto & predicate = filter_dag.findInOutputs(filter_column_name);
                    if (predicate.type == ActionsDAG::ActionType::INPUT)
                    {
                        /// The destination may have a column of this name, and on SELECT * both reach
                        /// one block, where Block::insert throws.
                        String alias_name = "__buffer_converted_filter";
                        for (size_t i = 0; filter_dag.tryFindInOutputs(alias_name) != nullptr
                                        || header_after_adding_defaults.has(alias_name); ++i)
                            alias_name = "__buffer_converted_filter_" + std::to_string(i);
                        const auto & alias = filter_dag.addAlias(predicate, alias_name);

                        /// The predicate's first occurrence becomes the alias; the node returns once as
                        /// data where it has that role.
                        size_t occurrences = 0;
                        ActionsDAG::NodeRawConstPtrs new_outputs;
                        new_outputs.reserve(filter_dag.getOutputs().size() + 1);
                        for (const auto * output : filter_dag.getOutputs())
                        {
                            if (output != &predicate)
                                new_outputs.push_back(output);
                            else if (++occurrences == 1)
                                new_outputs.push_back(&alias);
                        }
                        if (occurrences > 1 || !remove_filter_column)
                            new_outputs.push_back(&predicate);
                        filter_dag.getOutputs() = std::move(new_outputs);

                        /// The alias is internal to the destination read, so it goes after filtering.
                        filter_column_name = alias_name;
                        remove_filter_column = true;
                    }

                    Names filter_outputs;
                    std::vector<size_t> passthrough_positions;
                    filter_outputs.reserve(filter_dag.getOutputs().size());
                    for (const auto * output : filter_dag.getOutputs())
                    {
                        if (output->type == ActionsDAG::ActionType::INPUT)
                            passthrough_positions.push_back(filter_outputs.size());
                        filter_outputs.push_back(output->result_name);
                    }

                    /// A column the filter consumes leaves the read unless it is also an output of the filter,
                    /// so keep the ones the fill of the missing columns reads as pass-throughs.
                    Names consumed_fill_support;
                    for (const auto * input : filter_dag.getInputs())
                        if (fill_support.contains(input->result_name))
                            consumed_fill_support.push_back(input->result_name);

                    auto merged = ActionsDAG::merge(converting_dag.clone(), std::move(filter_dag));

                    NameSet filter_output_names(filter_outputs.begin(), filter_outputs.end());
                    for (const auto & name : consumed_fill_support)
                    {
                        if (!filter_output_names.insert(name).second)
                            continue;

                        if (!merged.tryRestoreColumn(name))
                            throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Cannot preserve column {} required to fill a column missing in the destination of Buffer table",
                                backQuoteIfNeed(name));

                        passthrough_positions.push_back(filter_outputs.size());
                        filter_outputs.push_back(name);
                    }

                    merged.removeUnusedActions(filter_outputs);

                    /// merge() maps the filter's inputs onto the prefix's outputs, so these inputs are
                    /// the destination-typed columns and restoring a pass-through adds no actions.
                    std::unordered_map<std::string_view, const ActionsDAG::Node *> destination_inputs;
                    for (const auto * input : merged.getInputs())
                        destination_inputs.emplace(input->result_name, input);

                    auto & merged_outputs = merged.getOutputs();
                    for (size_t position : passthrough_positions)
                    {
                        auto it = destination_inputs.find(filter_outputs[position]);
                        if (it != destination_inputs.end() && merged_outputs[position]->result_name == filter_outputs[position])
                            merged_outputs[position] = it->second;
                    }

                    /// The replaced conversions are no longer reachable, but `ExpressionActions` executes every
                    /// node of the DAG. Drop them, so a column that only passes through is not cast to the
                    /// `Buffer` type at all: that costs time and can throw for a value the type cannot hold.
                    merged.removeUnusedActions(/* allow_remove_inputs = */ false);

                    return merged;
                };

                if (src_table_query_info.row_level_filter)
                {
                    auto row_level_filter = std::make_shared<FilterDAGInfo>();
                    row_level_filter->column_name = src_table_query_info.row_level_filter->column_name;
                    row_level_filter->do_remove_column = src_table_query_info.row_level_filter->do_remove_column;
                    row_level_filter->actions = merge_converting_prefix(
                        src_table_query_info.row_level_filter->actions.clone(),
                        row_level_filter->column_name,
                        row_level_filter->do_remove_column);
                    src_table_query_info.row_level_filter = std::move(row_level_filter);
                }

                if (src_table_query_info.prewhere_info)
                {
                    auto prewhere_info = std::make_shared<PrewhereInfo>(src_table_query_info.prewhere_info->clone());
                    auto merged_prewhere = merge_converting_prefix(
                        std::move(prewhere_info->prewhere_actions),
                        prewhere_info->prewhere_column_name,
                        prewhere_info->remove_prewhere_column);
                    prewhere_info->prewhere_actions = std::move(merged_prewhere);
                    src_table_query_info.prewhere_info = std::move(prewhere_info);
                }

                src_table_query_info.initial_storage_snapshot = storage_snapshot;
                destination->read(
                        query_plan, columns_intersection, destination_snapshot, src_table_query_info,
                        local_context, processed_stage, max_block_size, num_streams);

                if (query_plan.isInitialized() && processed_stage <= QueryProcessingStage::FetchColumns)
                {
                    /** The code below converts columns from metadata_snapshot to columns from destination_metadata_snapshot.
                      * This conversion is not applicable for processed_stage > FetchColumns.
                      * Instead, we rely on the converting actions at the end of this function.
                      */
                    /// The defaults of the missing columns are computed over the Buffer types, so convert first.
                    ColumnsWithTypeAndName converted_columns;
                    for (const auto & column : *query_plan.getCurrentHeader())
                    {
                        auto our_column = get_our_column(column.name);
                        if (our_column && (fill_inputs.contains(column.name) || std::ranges::find(column_names, column.name) != column_names.end()))
                            converted_columns.emplace_back(our_column->type, column.name);
                        else
                            converted_columns.push_back(column);
                    }

                    auto actions_dag = ActionsDAG::makeConvertingActions(
                            query_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                            converted_columns,
                            ActionsDAG::MatchColumnsMode::Name,
                            local_context);

                    /// The row-count column is read only for its number of rows, so no default may resolve its name to it:
                    /// the name is not a column, the `Nested` group of the columns named `<name>.<member>` or a name a default uses.
                    if (!row_count_column.empty())
                    {
                        NameSet taken_names;
                        for (const auto & column : metadata_snapshot->getColumns())
                        {
                            taken_names.insert(Nested::extractTableName(column.name));
                            if (column.default_desc.expression)
                                collectExpressionNames(column.default_desc.expression, taken_names);
                        }
                        String row_count_alias = "__buffer_row_count";
                        for (size_t i = 0; taken_names.contains(row_count_alias); ++i)
                            row_count_alias = "__buffer_row_count_" + std::to_string(i);
                        for (auto & output : actions_dag.getOutputs())
                            if (output->result_name == row_count_column)
                                output = &actions_dag.addAlias(*output, row_count_alias);
                    }

                    auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(actions_dag));

                    converting->setStepDescription("Convert destination table columns to Buffer table structure");
                    query_plan.addStep(std::move(converting));

                    const auto converted_header_ptr = query_plan.getCurrentHeader();
                    const auto & converted_header = *converted_header_ptr;
                    NamesAndTypesList columns_to_fill;
                    NameSet columns_to_fill_names;
                    auto add_column_to_fill = [&](NameAndTypePair column)
                    {
                        if (columns_to_fill_names.insert(column.name).second)
                            columns_to_fill.push_back(std::move(column));
                    };
                    for (const String & column_name : column_names)
                    {
                        if (const auto * column = converted_header.findByName(column_name))
                            add_column_to_fill(NameAndTypePair(column_name, column->type));
                        else
                            add_column_to_fill(get_column_to_fill(column_name));
                    }
                    for (const String & name : fill_closure)
                        add_column_to_fill(storage_snapshot->getColumn(GetColumnsOptions::AllPhysical, name));

                    ActionsDAG actions(converted_header.getColumnsWithTypeAndName());
                    Block fill_header = converted_header;
                    auto add_missing_columns = [&](const NamesAndTypesList & columns)
                    {
                        NamesAndTypesList outputs = fill_header.getNamesAndTypesList();
                        for (const auto & column : columns)
                            if (!fill_header.has(column.name))
                                outputs.push_back(column);
                        auto step = addMissingDefaults(fill_header, outputs, metadata_snapshot->getColumns(), local_context);

                        /// A default may read a subcolumn of a converted column or of one filled by an earlier step.
                        auto inputs_extraction = createSubcolumnsExtractionActions(fill_header, step.getRequiredColumnsNames(), local_context);
                        if (!inputs_extraction.getOutputs().empty())
                            step = ActionsDAG::merge(std::move(inputs_extraction), std::move(step));
                        fill_header = step.updateHeader(fill_header);
                        actions = ActionsDAG::merge(std::move(actions), std::move(step));
                    };
                    for (const String & name : columns_to_fill_first)
                    {
                        /// The missing physical columns it reads are filled with it, e.g. a `Nested` member with its sizes.
                        NamesAndTypesList step_columns{storage_snapshot->getColumn(GetColumnsOptions::All, name)};
                        Names reached{name};
                        for (size_t i = 0; i < reached.size(); ++i)
                        {
                            auto it = fill_dependencies.find(reached[i]);
                            if (it == fill_dependencies.end())
                                continue;
                            for (const String & dependency : it->second)
                            {
                                if (std::ranges::find(reached, dependency) != reached.end())
                                    continue;
                                reached.push_back(dependency);
                                if (auto column = storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, dependency))
                                    step_columns.push_back(*column);
                            }
                        }
                        add_missing_columns(step_columns);
                    }
                    add_missing_columns(columns_to_fill);

                    auto outputs_extraction = createSubcolumnsExtractionActions(Block(actions.getResultColumns()), column_names, local_context);
                    if (!outputs_extraction.getOutputs().empty())
                        actions = ActionsDAG::merge(std::move(actions), std::move(outputs_extraction));
                    actions.removeUnusedActions(column_names, /*allow_remove_inputs=*/ false);

                    auto adding_missed = std::make_unique<ExpressionStep>(
                            query_plan.getCurrentHeader(),
                            std::move(actions));

                    adding_missed->setStepDescription("Add columns missing in destination table");
                    query_plan.addStep(std::move(adding_missed));
                }
            }
        }

        if (query_plan.isInitialized())
        {
            query_plan.addStorageHolder(destination);
            query_plan.addTableLock(std::move(destination_lock));
        }
    }

    Pipe pipe_from_buffers;
    {
        Pipes pipes_from_buffers;
        pipes_from_buffers.reserve(num_shards);
        for (auto & buf : buffers)
            pipes_from_buffers.emplace_back(std::make_shared<BufferSource>(column_names, buf, storage_snapshot, getStorageID()));

        pipe_from_buffers = Pipe::unitePipes(std::move(pipes_from_buffers));
        if (query_info.input_order_info)
        {
            /// Each buffer has one block, and it not guaranteed that rows in each block are sorted by order keys
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<PartialSortingTransform>(header, query_info.input_order_info->sort_description_for_merging, 0);
            });
        }
    }

    if (pipe_from_buffers.empty())
        return;

    QueryPlan buffers_plan;

    /** If the sources from the table were processed before some non-initial stage of query execution,
      * then sources from the buffers must also be wrapped in the processing pipeline before the same stage.
      */
    /// TODO: Find a way to support projections for StorageBuffer
    if (processed_stage > QueryProcessingStage::FetchColumns)
    {
        /// The buffers plan is united with the table plan in the same process, where nothing
        /// unmarshalls its blocks, so `BlocksMarshallingStep` must not be added to it.
        auto buffers_select_query_options = SelectQueryOptions(processed_stage).positionalArgumentsAlreadyResolved();
        buffers_select_query_options.is_local_plan_for_distributed_query = true;
        buffers_select_query_options.view_source_in_subqueries
            = query_info.planner_context && query_info.planner_context->isViewSourceInSubqueries();
        /// The query is printed from the resolved query tree: read its table names as written.
        buffers_select_query_options.allowCompoundTableIdentifierQualification(false);

        /// Column kinds must match this table, so the query below requests only the columns the buffers provide.
        auto storage = std::make_shared<StorageValues>(
                getStorageID(),
                storage_snapshot->metadata->getColumns(),
                std::move(pipe_from_buffers),
                storage_snapshot->metadata->virtuals);

        /// The buffers' analyzer rebuilds the `grouping` specializations that do not resolve from the query text.
        auto query_tree = query_info.query_tree->clone();
        removeGroupingFunctionSpecializations(query_tree, /*keep_ordinary=*/ true);

        auto interpreter
            = InterpreterSelectQueryAnalyzer(queryNodeToSelectQuery(query_tree), local_context, buffers_select_query_options, storage);
        interpreter.addStorageLimits(*query_info.storage_limits);
        buffers_plan = std::move(interpreter).extractQueryPlan();
    }
    else
    {
        if (query_info.row_level_filter)
        {
            ExpressionActionsSettings actions_settings(local_context);
            auto actions = std::make_shared<ExpressionActions>(query_info.row_level_filter->actions.clone(), actions_settings);
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                        header,
                        actions,
                        query_info.row_level_filter->column_name,
                        query_info.row_level_filter->do_remove_column);
            });
        }

        if (query_info.prewhere_info)
        {
            ExpressionActionsSettings actions_settings(local_context);
            auto actions = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone(), actions_settings);
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                        header,
                        actions,
                        query_info.prewhere_info->prewhere_column_name,
                        query_info.prewhere_info->remove_prewhere_column);
            });
        }

        for (const auto & processor : pipe_from_buffers.getProcessors())
            processor->setStorageLimits(query_info.storage_limits);

        auto read_from_buffers = std::make_unique<ReadFromPreparedSource>(std::move(pipe_from_buffers));
        read_from_buffers->setStepDescription("Read from buffers of Buffer table");
        buffers_plan.addStep(std::move(read_from_buffers));
    }

    if (!query_plan.isInitialized())
    {
        query_plan = std::move(buffers_plan);
        return;
    }

    auto result_header = buffers_plan.getCurrentHeader();

    /// Reading the destination table can return a full column where the plan over the buffers keeps
    /// it constant (e.g. constants come back materialized from a `Distributed` destination), and a
    /// full column cannot be converted back to a constant. Materialize such constants in the buffers
    /// branch and unite the branches on the materialized header.
    {
        const auto & destination_header = *query_plan.getCurrentHeader();
        ColumnsWithTypeAndName materialized_columns;
        materialized_columns.reserve(result_header->columns());
        bool buffers_header_changed = false;
        for (const auto & column : *result_header)
        {
            auto materialized_column = column;
            if (column.column && isColumnConst(*column.column))
            {
                const auto * destination_column = destination_header.findByName(column.name);
                if (destination_column && (!destination_column->column || !isColumnConst(*destination_column->column)))
                {
                    materialized_column.column = column.column->convertToFullColumnIfConst();
                    buffers_header_changed = true;
                }
            }
            materialized_columns.push_back(std::move(materialized_column));
        }

        if (buffers_header_changed)
        {
            auto materialize_actions_dag = ActionsDAG::makeConvertingActions(
                    result_header->getColumnsWithTypeAndName(),
                    materialized_columns,
                    ActionsDAG::MatchColumnsMode::Name,
                    local_context);

            auto materializing = std::make_unique<ExpressionStep>(result_header, std::move(materialize_actions_dag));
            buffers_plan.addStep(std::move(materializing));
            result_header = buffers_plan.getCurrentHeader();
        }
    }

    /// Convert structure from table to structure from buffer.
    if (!blocksHaveEqualStructure(*query_plan.getCurrentHeader(), *result_header))
    {
        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
                query_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                result_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                local_context);

        auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(convert_actions_dag));
        query_plan.addStep(std::move(converting));
    }

    SharedHeaders input_headers;
    input_headers.emplace_back(query_plan.getCurrentHeader());
    input_headers.emplace_back(buffers_plan.getCurrentHeader());

    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(query_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(buffers_plan)));
    query_plan = QueryPlan();

    auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
    union_step->setStepDescription("Unite sources from Buffer table");
    query_plan.unitePlans(std::move(union_step), std::move(plans));
}


static void appendBlock(LoggerPtr log, const Block & from, Block & to)
{
    size_t rows = from.rows();
    size_t old_bytes = to.bytes();

    if (to.empty())
        to = from.cloneEmpty();

    assertBlocksHaveEqualStructure(from, to, "Buffer");

    from.checkNumberOfRows();
    to.checkNumberOfRows();

    /// Take checkpoints of all destination columns before any modifications
    /// to be able to rollback in case of an exception in the middle of insertion.
    ColumnCheckpoints checkpoints;
    checkpoints.reserve(to.columns());
    for (size_t column_no = 0; column_no < to.columns(); ++column_no)
        checkpoints.push_back(to.getByPosition(column_no).column->getCheckpoint());

    MutableColumnPtr last_col;
    size_t mutated_columns = 0;
    try
    {
        ServerOwnedMemoryScope temporarily_disable_memory_tracker;

        for (size_t column_no = 0, columns = to.columns(); column_no < columns; ++column_no)
        {
            const IColumn & col_from = *from.getByPosition(column_no).column.get();
            {
                /// Usually IColumn::mutate() here will simply move pointers,
                /// however in case of parallel reading from it via SELECT, it
                /// is possible for the full IColumn::clone() here, and in this
                /// case it may fail due to MEMORY_LIMIT_EXCEEDED, and this
                /// breaks the rollback, since the column got lost, it is
                /// neither in last_col nor in "to" block.
                ///
                /// The safest option here, is to do a full clone every time,
                /// however, it is overhead. And it looks like the only
                /// exception that is possible here is MEMORY_LIMIT_EXCEEDED,
                /// and it is better to simply suppress it, to avoid overhead
                /// for every INSERT into Buffer (Anyway we have a
                /// LOGICAL_ERROR in rollback that will bail if something else
                /// will happens here).
                LockMemoryExceptionInThread temporarily_ignore_any_memory_limits(VariableContext::Global);
                last_col = IColumn::mutate(std::move(to.getByPosition(column_no).column));
            }
            ++mutated_columns;

            /// In case of ColumnAggregateFunction aggregate states will
            /// be allocated from the query context but can be destroyed from the
            /// server context (in case of background flush), and thus memory
            /// will be leaked from the query, but only tracked memory, not
            /// memory itself.
            ///
            /// To avoid this, prohibit sharing the aggregate states.
            last_col->ensureOwnership();
            last_col->insertRangeFrom(col_from, 0, rows);

            {
                DENY_ALLOCATIONS_IN_SCOPE;
                to.getByPosition(column_no).column = std::move(last_col);
            }
        }
        CurrentMetrics::add(CurrentMetrics::StorageBufferRows, rows);
        /// `bytes` can decrease: an empty LowCardinality column that adopts a shared dictionary stops counting its own.
        CurrentMetrics::add(CurrentMetrics::StorageBufferBytes, static_cast<Int64>(to.bytes()) - static_cast<Int64>(old_bytes));
    }
    catch (...)
    {
        /// Rollback changes.

        /// In case of rollback, it is better to ignore memory limits instead of abnormal server termination.
        /// So ignore any memory limits, even global (since memory tracking has drift).
        LockMemoryExceptionInThread temporarily_ignore_any_memory_limits(VariableContext::Global);

        /// But first log exception to get more details in case of LOGICAL_ERROR
        tryLogCurrentException(log, "Caught exception while adding data to buffer, rolling back...");

        try
        {
            for (size_t column_no = 0; column_no < mutated_columns; ++column_no)
            {
                ColumnPtr & col_to = to.getByPosition(column_no).column;
                /// If there is no column, the exception was thrown in the middle of append,
                /// during insertRangeFrom() — move last_col back so we can roll it back.
                if (!col_to)
                {
                    col_to = std::move(last_col);
                    /// Suppress clang-tidy [bugprone-use-after-move]
                    last_col = {};
                }
                /// But if there is still nothing, abort
                if (!col_to)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No column to rollback");

                /// Rollback to the state before the exception.
                auto mutable_col = IColumn::mutate(std::move(col_to));
                mutable_col->rollback(*checkpoints[column_no]);
                col_to = std::move(mutable_col);
            }
        }
        catch (...)
        {
            /// In case when we cannot rollback, do not leave incorrect state in memory.
            std::terminate();
        }

        throw;
    }
}


class BufferSink final : public SinkToStorage, WithContext
{
public:
    explicit BufferSink(
        StorageBuffer & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        const ContextPtr & context_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock())), WithContext(context_)
        , storage(storage_)
        , metadata_snapshot(metadata_snapshot_)
    {
        // Check table structure.
        metadata_snapshot->check(getHeader(), true);
    }

    String getName() const override { return "BufferSink"; }

    void consume(Chunk & chunk) override
    {
        size_t rows = chunk.getNumRows();
        if (!rows)
            return;

        auto block = getHeader().cloneWithColumns(chunk.getColumns());

        StoragePtr destination = storage.getDestinationTable();
        if (destination)
        {
            getContext()->checkAccess(AccessType::INSERT, destination->getStorageID());
            destination = DatabaseCatalog::instance().tryGetTable(storage.destination_id, storage.getContext());
            if (destination.get() == &storage)
                throw Exception(ErrorCodes::INFINITE_LOOP, "Destination table is myself. Write will cause infinite loop.");
        }

        size_t bytes = block.bytes();

        storage.lifetime_writes.rows += rows;
        storage.lifetime_writes.bytes += bytes;

        /// If the block already exceeds the maximum limit, then we skip the buffer.
        if (rows > storage.max_thresholds.rows || bytes > storage.max_thresholds.bytes)
        {
            if (destination)
            {
                LOG_DEBUG(storage.log, "Writing block with {} rows, {} bytes directly.", rows, bytes);
                storage.writeBlockToDestination(block, destination, getContext().get());
            }
            return;
        }

        /// We distribute the load on the shards by the stream number.
        const auto start_shard_num = getThreadId() % storage.num_shards;

        /// We loop through the buffers, trying to lock mutex. No more than one lap.
        auto shard_num = start_shard_num;

        StorageBuffer::Buffer * least_busy_buffer = nullptr;
        std::unique_lock<std::mutex> least_busy_lock;
        size_t least_busy_shard_rows = 0;

        for (size_t try_no = 0; try_no < storage.num_shards; ++try_no)
        {
            std::unique_lock lock(storage.buffers[shard_num].tryLock());

            if (lock.owns_lock())
            {
                size_t num_rows = storage.buffers[shard_num].data.rows();
                if (!least_busy_buffer || num_rows < least_busy_shard_rows)
                {
                    least_busy_buffer = &storage.buffers[shard_num];
                    least_busy_lock = std::move(lock);
                    least_busy_shard_rows = num_rows;
                }
            }

            shard_num = (shard_num + 1) % storage.num_shards;
        }

        /// If you still can not lock anything at once, then we'll wait on mutex.
        if (!least_busy_buffer)
        {
            least_busy_buffer = &storage.buffers[start_shard_num];
            least_busy_lock = least_busy_buffer->lockForWriting();
        }
        insertIntoBuffer(block, *least_busy_buffer, metadata_snapshot->metadata_version);
        least_busy_lock.unlock();

        storage.reschedule(0);
    }
private:
    StorageBuffer & storage;
    StorageMetadataPtr metadata_snapshot;

    void insertIntoBuffer(const Block & block, StorageBuffer::Buffer & buffer, int32_t metadata_version)
    {
        time_t current_time = time(nullptr);

        /// Sort the columns in the block. This is necessary to make it easier to concatenate the blocks later.
        Block sorted_block = block.sortColumns();

        if (storage.checkThresholds(buffer, /* direct= */true, current_time, sorted_block.rows(), sorted_block.bytes()) ||
            buffer.metadata_version != metadata_version)
        {
            /** If, after inserting the buffer, the constraints are exceeded, then we will reset the buffer.
              * This also protects against unlimited consumption of RAM, since if it is impossible to write to the table,
              *  an exception will be thrown, and new data will not be added to the buffer.
              */

            LOG_DEBUG(storage.log, "Flush buffer by threshold");
            storage.flushBuffer(buffer, false /* check_thresholds */, true /* locked */);
            buffer.metadata_version = metadata_version;
        }

        if (!buffer.first_write_time)
            buffer.first_write_time = current_time;

        size_t old_rows = buffer.data.rows();
        size_t old_bytes = buffer.data.allocatedBytes();

        appendBlock(storage.log, sorted_block, buffer.data);

        storage.total_writes.rows += (buffer.data.rows() - old_rows);
        /// The allocation can shrink after sorting.
        size_t new_bytes = buffer.data.allocatedBytes();
        if (new_bytes >= old_bytes)
            storage.total_writes.bytes += new_bytes - old_bytes;
        else
            storage.total_writes.bytes -= old_bytes - new_bytes;
    }
};


SinkToStoragePtr StorageBuffer::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    return std::make_shared<BufferSink>(*this, metadata_snapshot, local_context);
}


void StorageBuffer::startup()
{
    if (getContext()->getSettingsRef()[Setting::readonly])
    {
        LOG_WARNING(log, "Storage {} is run with readonly settings, it will not be able to insert data. Set appropriate buffer_profile to fix this.", getName());
    }

    flush_handle->activateAndSchedule();
}


size_t StorageBuffer::flushBufferedRowsBeforeShutdown()
{
    /// Sequential and without the threshold check: this runs once per shutdown, before any database
    /// is gone, and every buffer that holds anything has to move now. The destination may be another
    /// `Buffer` that is drained by a later pass of the caller's loop.
    size_t buffers_flushed = 0;
    for (auto & buffer : buffers)
    {
        if (flushBuffer(buffer, /*check_thresholds=*/ false, /*locked=*/ false))
            ++buffers_flushed;
    }
    return buffers_flushed;
}


void StorageBuffer::flushAndPrepareForShutdown()
{
    if (!flush_handle)
        return;

    flush_handle->deactivate();

    try
    {
        const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        optimize(nullptr /*query*/, metadata_snapshot, {} /*partition*/, false /*final*/, false /*deduplicate*/, {}, false /*cleanup*/, getContext());
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


/** NOTE If you do OPTIMIZE after insertion,
  * it does not guarantee, that all data will be in destination table at the time of next SELECT just after OPTIMIZE.
  *
  * Because in case if there was already running flushBuffer method,
  *  then call to flushBuffer inside OPTIMIZE will see empty buffer and return quickly,
  *  but at the same time, the already running flushBuffer method possibly is not finished,
  *  so next SELECT will observe missing data.
  *
  * This kind of race condition make very hard to implement proper tests.
  */
bool StorageBuffer::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & /* deduplicate_by_columns */,
    bool cleanup,
    ContextPtr /*context*/)
{
    if (partition)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Partition cannot be specified when optimizing table of type Buffer");

    if (final)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FINAL cannot be specified when optimizing table of type Buffer");

    if (deduplicate)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DEDUPLICATE cannot be specified when optimizing table of type Buffer");

    if (cleanup)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CLEANUP cannot be specified when optimizing table of type Buffer");

    LOG_DEBUG(log, "Running optimize of buffers.");
    flushAllBuffers(false);
    return true;
}

bool StorageBuffer::supportsPrewhere() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsPrewhere();
    return false;
}

std::optional<NameSet> StorageBuffer::supportedPrewhereColumns() const
{
    auto destination = getDestinationTable();
    if (!destination)
        return NameSet{};

    /// A type declared differently than in the destination is fine: read() prepends a converting
    /// prefix to the filter. But the filter is forwarded into the raw destination read, so the
    /// column must be physical there just like here: an ALIAS twin has no input the filter binds to.
    auto own_metadata = getInMemoryMetadataPtr(getContext(), false);
    const auto & own_columns_description = own_metadata->getColumns();
    auto destination_metadata = destination->getInMemoryMetadataPtr(getContext(), false);
    const auto & destination_columns = destination_metadata->getColumns();
    NameSet supported_columns;
    for (const auto & column : own_columns_description.getAll())
    {
        if (!destination_columns.tryGetColumn(GetColumnsOptions::All, column.name))
            continue;
        const auto own_kind = own_columns_description.getDefault(column.name).value_or(ColumnDefault{}).kind;
        const auto destination_kind = destination_columns.getDefault(column.name).value_or(ColumnDefault{}).kind;
        if (columnDefaultKindHasSameType(own_kind, destination_kind))
            supported_columns.insert(column.name);
    }

    /// And only if the destination itself allows them, so the constraint holds transitively.
    if (const auto destination_supported_columns = destination->supportedPrewhereColumns())
        std::erase_if(supported_columns, [&](const auto & name) { return !destination_supported_columns->contains(name); });

    return supported_columns;
}

bool StorageBuffer::supportedPrewhereColumnsIncludeSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportedPrewhereColumnsIncludeSubcolumns();
    return false;
}

bool StorageBuffer::canMoveConditionsToPrewhere() const
{
    if (auto destination = getDestinationTable())
        return destination->canMoveConditionsToPrewhere();
    return false;
}

bool StorageBuffer::supportsOptimizationToSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsOptimizationToSubcolumns();
    return false;
}

bool StorageBuffer::supportsOptimizationToTupleElementSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsOptimizationToTupleElementSubcolumns();
    return false;
}

bool StorageBuffer::hasBucketedMapSerialization() const
{
    if (auto destination = getDestinationTable())
        return destination->hasBucketedMapSerialization();
    return false;
}

bool StorageBuffer::checkThresholds(const Buffer & buffer, bool direct, time_t current_time, size_t additional_rows, size_t additional_bytes) const
{
    time_t time_passed = 0;
    if (buffer.first_write_time)
        time_passed = current_time - buffer.first_write_time;

    size_t rows = buffer.data.rows() + additional_rows;
    size_t bytes = buffer.data.bytes() + additional_bytes;

    return checkThresholdsImpl(direct, rows, bytes, time_passed);
}


bool StorageBuffer::checkThresholdsImpl(bool direct, size_t rows, size_t bytes, time_t time_passed) const
{
    if (time_passed > min_thresholds.time && rows > min_thresholds.rows && bytes > min_thresholds.bytes)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedAllMinThresholds);
        return true;
    }

    if (time_passed > max_thresholds.time)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedTimeMaxThreshold);
        return true;
    }

    if (rows > max_thresholds.rows)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedRowsMaxThreshold);
        return true;
    }

    if (bytes > max_thresholds.bytes)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedBytesMaxThreshold);
        return true;
    }

    if (!direct)
    {
        if (flush_thresholds.time && time_passed > flush_thresholds.time)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedTimeFlushThreshold);
            return true;
        }

        if (flush_thresholds.rows && rows > flush_thresholds.rows)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedRowsFlushThreshold);
            return true;
        }

        if (flush_thresholds.bytes && bytes > flush_thresholds.bytes)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedBytesFlushThreshold);
            return true;
        }
    }

    return false;
}


void StorageBuffer::flushAllBuffers(bool check_thresholds)
{
    std::optional<ThreadPoolCallbackRunnerLocal<void>> runner;
    if (flush_pool)
        runner.emplace(*flush_pool, ThreadName::BACKGROUND_BUFFER_FLUSH_SCHEDULE_POOL);
    for (auto & buf : buffers)
    {
        if (runner)
        {
            /// Passing buf as a reference is fine since it's a reference to this, which outlives the runner
            runner->enqueueAndKeepTrack([this, &buf, check_thresholds]()
            {
                flushBuffer(buf, check_thresholds, false);
            });
        }
        else
        {
            flushBuffer(buf, check_thresholds, false);
        }
    }
    if (runner)
        runner->waitForAllToFinishAndRethrowFirstError();
}


bool StorageBuffer::flushBuffer(Buffer & buffer, bool check_thresholds, bool locked)
{
    Block block_to_write;
    time_t current_time = time(nullptr);

    std::optional<std::unique_lock<std::mutex>> lock;
    if (!locked)
        lock.emplace(buffer.lockForReading());

    time_t time_passed = 0;
    size_t rows = buffer.data.rows();
    size_t bytes = buffer.data.bytes();
    if (buffer.first_write_time)
        time_passed = current_time - buffer.first_write_time;

    if (check_thresholds)
    {
        if (!checkThresholdsImpl(/* direct= */false, rows, bytes, time_passed))
            return false;
    }

    buffer.data.swap(block_to_write);
    buffer.first_write_time = 0;

    size_t block_rows = block_to_write.rows();
    size_t block_bytes = block_to_write.bytes();
    size_t block_allocated_bytes_delta = block_to_write.allocatedBytes() - buffer.data.allocatedBytes();

    CurrentMetrics::sub(CurrentMetrics::StorageBufferRows, block_rows);
    CurrentMetrics::sub(CurrentMetrics::StorageBufferBytes, block_bytes);

    ProfileEvents::increment(ProfileEvents::StorageBufferFlush);

    if (!destination_id)
    {
        total_writes.rows -= block_rows;
        total_writes.bytes -= block_allocated_bytes_delta;

        LOG_DEBUG(log, "Flushing buffer with {} rows (discarded), {} bytes, age {} seconds {}.", rows, bytes, time_passed, (check_thresholds ? "(bg)" : "(direct)"));
        return true;
    }

    /** For simplicity, buffer is locked during write.
        * We could unlock buffer temporary, but it would lead to too many difficulties:
        * - data, that is written, will not be visible for SELECTs;
        * - new data could be appended to buffer, and in case of exception, we must merge it with old data, that has not been written;
        * - this could lead to infinite memory growth.
        */

    Stopwatch watch;
    try
    {
        writeBlockToDestination(block_to_write, getDestinationTable());
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferErrorOnFlush);

        /// Return the block to its place in the buffer.

        CurrentMetrics::add(CurrentMetrics::StorageBufferRows, block_to_write.rows());
        CurrentMetrics::add(CurrentMetrics::StorageBufferBytes, block_to_write.bytes());

        buffer.data.swap(block_to_write);

        if (!buffer.first_write_time)
            buffer.first_write_time = current_time;

        /// After a while, the next write attempt will happen.
        throw;
    }

    total_writes.rows -= block_rows;
    total_writes.bytes -= block_allocated_bytes_delta;

    UInt64 milliseconds = watch.elapsedMilliseconds();
    LOG_DEBUG(log, "Flushing buffer with {} rows, {} bytes, age {} seconds, took {} ms {}.", rows, bytes, time_passed, milliseconds, (check_thresholds ? "(bg)" : "(direct)"));
    return true;
}


void StorageBuffer::writeBlockToDestination(const Block & block, StoragePtr table, const Context * query_context)
{
    if (!destination_id || block.empty())
        return;

    if (!table)
    {
        LOG_ERROR(log, "Destination table {} doesn't exist. Block of data is discarded.", destination_id.getNameForLogs());
        return;
    }
    auto destination_metadata_snapshot = table->getInMemoryMetadataPtr(getContext(), false);

    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = destination_id;

    /** We will insert columns that are the intersection set of columns of the buffer table and the subordinate table.
      * This will support some of the cases (but not all) when the table structure does not match.
      */
    Block structure_of_destination_table = allow_materialized ? destination_metadata_snapshot->getSampleBlock()
                                                              : destination_metadata_snapshot->getSampleBlockNonMaterialized();
    Block block_to_write;
    for (size_t i : collections::range(0, structure_of_destination_table.columns()))
    {
        const auto & dst_col = structure_of_destination_table.getByPosition(i);
        if (block.has(dst_col.name))
            block_to_write.insert(block.getByName(dst_col.name));
    }

    if (block_to_write.columns() == 0)
    {
        LOG_ERROR(log, "Destination table {} have no common columns with block in buffer. Block of data is discarded.", destination_id.getNameForLogs());
        return;
    }

    if (block_to_write.columns() != block.columns())
        LOG_WARNING(log, "Not all columns from block in buffer exist in destination table {}. Some columns are discarded.", destination_id.getNameForLogs());

    auto list_of_columns = make_intrusive<ASTExpressionList>();
    insert->columns = list_of_columns;
    list_of_columns->children.reserve(block_to_write.columns());
    for (const auto & column : block_to_write)
        list_of_columns->children.push_back(make_intrusive<ASTIdentifier>(column.name));

    auto insert_context = Context::createCopy(getContext());
    insert_context->makeQueryContext();
    if (query_context)
        insert_context->shareQueryMaxThreadsSnapshot(*query_context);

    InterpreterInsertQuery interpreter(
        insert,
        insert_context,
        allow_materialized,
        /* no_squash */ false,
        /* no_destination */ false,
        /* async_isnert */ false);

    auto block_io = interpreter.execute();
    PushingPipelineExecutor executor(block_io.pipeline);

    /// The interpreter takes its own (possibly refreshed) snapshot of the destination, so convert to its header.
    Block block_to_push;
    for (const auto & header_column : executor.getHeader())
    {
        auto column = block_to_write.getByName(header_column.name);
        if (!column.type->equals(*header_column.type))
        {
            LOG_WARNING(log, "Destination table {} have different type of column {} ({} != {}). Block of data is converted.", destination_id.getNameForLogs(), backQuoteIfNeed(column.name), header_column.type->getName(), column.type->getName());
            column.column = castColumn(column, header_column.type);
            column.type = header_column.type;
        }
        block_to_push.insert(std::move(column));
    }

    executor.start();
    executor.push(std::move(block_to_push));
    executor.finish();
}


void StorageBuffer::backgroundFlush()
{
    try
    {
        LOG_DEBUG(log, "Running background flush of buffers.");
        flushAllBuffers(true);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    reschedule(BACKGROUND_RESCHEDULE_MIN_DELAY);
}

void StorageBuffer::reschedule(size_t min_delay)
{
    time_t min_first_write_time = std::numeric_limits<time_t>::max();
    size_t rows = 0;
    size_t processed_buffers = 0;

    for (auto & buffer : buffers)
    {
        /// try_to_lock here to avoid waiting for other layers flushing to be finished,
        /// since the buffer table may:
        /// - push to Distributed table, that may take too much time,
        /// - push to table with materialized views attached,
        ///   this is also may take some time.
        ///
        /// try_to_lock is also ok for background flush, since if there is
        /// INSERT contended, then the reschedule will be done after
        /// INSERT will be done.
        std::unique_lock lock(buffer.tryLock());
        if (lock.owns_lock())
        {
            ++processed_buffers;
            if (!buffer.data.empty())
            {
                min_first_write_time = std::min(min_first_write_time, buffer.first_write_time);
                rows += buffer.data.rows();
            }
        }
    }

    /// will be rescheduled via INSERT
    if (!rows)
    {
        LOG_TRACE(log, "Skipping reschedule (processed buffers: {})", processed_buffers);
        return;
    }

    time_t current_time = time(nullptr);
    time_t time_passed = current_time - min_first_write_time;

    /// checkThresholdsImpl() uses strict comparison (> not >=), so we need to add offset to original time values
    static constexpr time_t THRESHOLD_COMPARISON_OFFSET = 1;

    /// For minimal threshold min_delay is ignored, since otherwise it will be triggered too frequently, once it is reached
    /// (while the Buffer cannot be flushed due to other min thresholds).
    size_t min = std::max<ssize_t>(min_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, 1);
    size_t max = std::max<ssize_t>(max_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, min_delay);
    size_t reschedule_sec = 0;
    if (flush_thresholds.time)
    {
        size_t flush = std::max<ssize_t>(flush_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, min_delay);
        reschedule_sec = std::min({min, max, flush});
    }
    else
    {
        reschedule_sec = std::min({min, max});
    }
    /// Schedule flush in background immediately, otherwise in case of frequent INSERTs we will never schedule the background flush
    if (reschedule_sec == 0)
        flush_handle->schedule();
    else
        flush_handle->scheduleAfter(reschedule_sec * 1000);
    LOG_TRACE(log, "Reschedule in {} sec (processed buffers: {}, rows in processed buffers: {}, time passed: {})", reschedule_sec, processed_buffers, rows, time_passed);
}

void StorageBuffer::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    std::optional<NameDependencies> name_deps{};
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::MODIFY_COLUMN
            && command.type != AlterCommand::Type::DROP_COLUMN && command.type != AlterCommand::Type::COMMENT_COLUMN
            && command.type != AlterCommand::Type::COMMENT_TABLE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());

        if (!command.ignore && tryExtractQuantizedCodecParams(command.codec))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
                getName(), backQuote(command.column_name));

        if (command.type == AlterCommand::Type::DROP_COLUMN && !command.clear)
        {
            if (!name_deps)
                name_deps = getDependentViewsByColumn(local_context);
            const auto & deps_mv = name_deps.value()[command.column_name];
            if (!deps_mv.empty())
            {
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER DROP column {} which is referenced by materialized view {}",
                    backQuoteIfNeed(command.column_name), toString(deps_mv));
            }
        }
    }
}

std::optional<UInt64> StorageBuffer::totalRows(ContextPtr query_context) const
{
    std::optional<UInt64> underlying_rows;
    /// A destination the user cannot see contributes nothing, as a missing one does.
    if (destination_id && query_context
        && query_context->getAccess()->isGranted(AccessType::SHOW_TABLES, destination_id.database_name, destination_id.table_name))
    {
        if (auto destination = getDestinationTable())
            underlying_rows = destination->totalRows(query_context);
    }

    return total_writes.rows + underlying_rows.value_or(0);
}

std::optional<UInt64> StorageBuffer::totalBytes(ContextPtr) const
{
    return total_writes.bytes;
}

void StorageBuffer::alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();
    checkAlterIsPossible(params, local_context);
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);

    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, local_context);
    new_metadata.metadata_version += 1;

    /// Check that the resulting metadata does not exceed max_query_size before flushing buffers.
    /// Otherwise a rejected ALTER would still flush rows into the destination table, mutating user-visible data.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, local_context);

    /// Flush buffers to the storage because BufferSource skips buffers with old metadata_version.
    optimize({} /*query*/, metadata_snapshot, {} /*partition_id*/, false /*final*/, false /*deduplicate*/, {}, false /*cleanup*/, local_context);

    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, true);
    setInMemoryMetadata(new_metadata);
}

static UInt64 checkUnderflowAndGetUInt64(const ASTPtr & arg, const String & arg_name)
{
    /**
      * Do not force UInt64 type for args, otherwise it'll be backward incompatible,
      * there are exponential notation usages for shortness.
      */
    const auto & value = arg->as<ASTLiteral &>().value;
    if (value.getType() != Field::Types::UInt64)
    {
        Int64 val = applyVisitor(FieldVisitorConvertToNumber<Int64>(), value);
        if (val < 0)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Argument '{}' must be non-negative value, get {}",
                arg_name, val);
        }
    }

    return applyVisitor(FieldVisitorConvertToNumber<UInt64>(), value);
}

void registerStorageBuffer(StorageFactory & factory);
void registerStorageBuffer(StorageFactory & factory)
{
    /** Buffer(db, table, num_buckets, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes)
      *
      * db, table - in which table to put data from buffer.
      * num_buckets - level of parallelism.
      * min_time, max_time, min_rows, max_rows, min_bytes, max_bytes - conditions for flushing the buffer,
      * flush_time, flush_rows, flush_bytes - conditions for flushing.
      */

    factory.registerStorage("Buffer", [](const StorageFactory::Arguments & args)
    {
        ASTs & engine_args = args.engine_args;

        if (engine_args.size() < 9 || engine_args.size() > 12)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Storage Buffer requires from 9 to 12 parameters: "
                            "destination_database, destination_table, num_buckets, min_time, max_time, min_rows, "
                            "max_rows, min_bytes, max_bytes[, flush_time, flush_rows, flush_bytes].");

        // Table and database name arguments accept expressions, evaluate them.
        engine_args[0] = evaluateConstantExpressionForDatabaseName(engine_args[0], args.getLocalContext());
        engine_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[1], args.getLocalContext());

        // After we evaluated all expressions, check that all arguments are
        // literals.
        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (!typeid_cast<ASTLiteral *>(engine_args[i].get()))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Storage Buffer expects a literal as an argument #{}, got '{}'"
                    " instead", i, engine_args[i]->formatForErrorMessage());
            }
        }

        size_t i = 0;

        String destination_database = checkAndGetLiteralArgument<String>(engine_args[i++], "destination_database");
        String destination_table = checkAndGetLiteralArgument<String>(engine_args[i++], "destination_table");

        UInt64 num_buckets = checkUnderflowAndGetUInt64(engine_args[i++], "num_buckets");
        if (num_buckets == 0)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'num_buckets' must be a positive integer, got '{}'",
                num_buckets);
        }

        StorageBuffer::Thresholds min;
        StorageBuffer::Thresholds max;
        StorageBuffer::Thresholds flush;

        min.time =  checkUnderflowAndGetUInt64(engine_args[i++], "min_time");
        max.time =  checkUnderflowAndGetUInt64(engine_args[i++], "max_time");
        min.rows =  checkUnderflowAndGetUInt64(engine_args[i++], "min_rows");
        max.rows =  checkUnderflowAndGetUInt64(engine_args[i++], "max_rows");
        min.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "min_bytes");
        max.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "max_bytes");
        if (engine_args.size() > i)
            flush.time = checkUnderflowAndGetUInt64(engine_args[i++], "flush_time");
        if (engine_args.size() > i)
            flush.rows = checkUnderflowAndGetUInt64(engine_args[i++], "flush_rows");
        if (engine_args.size() > i)
            flush.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "flush_bytes");

        /// If destination_id is not set, do not write data from the buffer, but simply empty the buffer.
        StorageID destination_id = StorageID::createEmpty();
        if (!destination_table.empty())
        {
            destination_id.database_name = args.getContext()->resolveDatabase(destination_database);
            destination_id.table_name = destination_table;
        }

        /// Infer an omitted structure here, so the constructor never reads the destination under
        /// the long-lived context it holds. A definition restored from metadata (including a short
        /// `ATTACH`) has no user, so it is neither access-checked nor resolved under one.
        ColumnsDescription columns = args.columns;
        if (columns.empty() && !destination_id.empty())
        {
            const bool from_existing_metadata = isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax;
            const ContextPtr & structure_context = from_existing_metadata ? args.getContext() : args.getLocalContext();
            if (!from_existing_metadata)
                args.getLocalContext()->checkAccess(AccessType::SHOW_COLUMNS, destination_id);

            auto destination = DatabaseCatalog::instance().getTable(destination_id, structure_context);

            /// An `Alias` reports its target's columns, so a structure inferred from one needs the
            /// privilege on the target that describing the target requires.
            if (const auto * alias = destination->as<StorageAlias>();
                !from_existing_metadata && alias
                && !alias->isTargetTableGranted(structure_context, AccessType::SHOW_COLUMNS, {}))
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Not enough privileges to describe metadata exposed by {}",
                    destination_id.getNameForLogs());

            auto destination_metadata = destination->getInMemoryMetadataPtr(structure_context, false);
            columns = destination_metadata->getColumns();
            columns.clearColumnTTLs();
        }

        if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()))
            checkNoQuantizedCodec(columns.getAll(), args.engine_name);

        return std::make_shared<StorageBuffer>(
            args.table_id,
            columns,
            args.constraints,
            args.comment,
            args.getContext(),
            num_buckets,
            min,
            max,
            flush,
            destination_id,
            static_cast<bool>(args.getLocalContext()->getSettingsRef()[Setting::insert_allow_materialized_columns]));
    },
    SecretArgumentsSpec{},
    {
        .supports_parallel_insert = true,
        .supports_schema_inference = true,
    },
    Documentation{
        .description = R"DOCS_MD(
Buffers the data to write in RAM, periodically flushing it to another table. During the read operation, data is read from the buffer and the other table simultaneously.

<Note>
A recommended alternative to the Buffer Table Engine is enabling [asynchronous inserts](/concepts/features/operations/insert/asyncinserts).
</Note>

```sql
Buffer(database, table, num_layers, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes [,flush_time [,flush_rows [,flush_bytes]]])
```

### Engine parameters {#engine-parameters}

#### `database` {#database}

`database` – Database name. You can use `currentDatabase()` or another constant expression that returns a string.

#### `table` {#table}

`table` – Table to flush data to.

#### `num_layers` {#num_layers}

`num_layers` – Parallelism layer. Physically, the table will be represented as `num_layers` of independent buffers.

#### `min_time`, `max_time`, `min_rows`, `max_rows`, `min_bytes`, and `max_bytes` {#min_time-max_time-min_rows-max_rows-min_bytes-and-max_bytes}

Conditions for flushing data from the buffer.

### Optional engine parameters {#optional-engine-parameters}

#### `flush_time`, `flush_rows`, and `flush_bytes` {#flush_time-flush_rows-and-flush_bytes}

Conditions for flushing data from the buffer in the background (omitted or zero means no `flush*` parameters).

Data is flushed from the buffer and written to the destination table if all the `min*` conditions or at least one `max*` condition are met.

Also, if at least one `flush*` condition is met, a flush is initiated in the background. This differs from `max*` since `flush*` allows you to configure background flushes separately to avoid adding latency for `INSERT` queries into Buffer tables.

#### `min_time`, `max_time`, and `flush_time` {#min_time-max_time-and-flush_time}

Condition for the time in seconds from the moment of the first write to the buffer.

#### `min_rows`, `max_rows`, and `flush_rows` {#min_rows-max_rows-and-flush_rows}

Condition for the number of rows in the buffer.

#### `min_bytes`, `max_bytes`, and `flush_bytes` {#min_bytes-max_bytes-and-flush_bytes}

Condition for the number of bytes in the buffer.

During the write operation, data is inserted into one or more random buffers (configured with `num_layers`). Or, if the data part to insert is large enough (greater than `max_rows` or `max_bytes`), it is written directly to the destination table, omitting the buffer.

The conditions for flushing the data are calculated separately for each of the `num_layers` buffers. For example, if `num_layers = 16` and `max_bytes = 100000000`, the maximum RAM consumption is 1.6 GB.

Example:

```sql
CREATE TABLE merge.hits_buffer AS merge.hits ENGINE = Buffer(merge, hits, 1, 10, 100, 10000, 1000000, 10000000, 100000000)
```

Creating a `merge.hits_buffer` table with the same structure as `merge.hits` and using the Buffer engine. When writing to this table, data is buffered in RAM and later written to the 'merge.hits' table. A single buffer is created and the data is flushed if either:
- 100 seconds have passed since the last flush (`max_time`) or
- 1 million rows have been written (`max_rows`) or
- 100 MB of data have been written (`max_bytes`) or
- 10 seconds have passed (`min_time`) and 10,000 rows (`min_rows`) and 10 MB (`min_bytes`) of data have been written

For example, if just one row has been written, after 100 seconds, it will be flushed, no matter what. But if many rows have been written, the data will be flushed sooner.

When the server is stopped, with `DROP TABLE` or `DETACH TABLE`, buffered data is also flushed to the destination table.

You can set empty strings in single quotation marks for the database and table name. This indicates the absence of a destination table. In this case, when the data flush conditions are reached, the buffer is simply cleared. This may be useful for keeping a window of data in memory.

When reading from a Buffer table, data is processed both from the buffer and from the destination table (if there is one).
Note that the Buffer table does not support an index. In other words, data in the buffer is fully scanned, which might be slow for large buffers. (For data in a subordinate table, the index that it supports will be used.)

If the set of columns in the Buffer table does not match the set of columns in a subordinate table, a subset of columns that exist in both tables is inserted.

If the types do not match for one of the columns in the Buffer table and a subordinate table, an error message is entered in the server log, and the buffer is cleared.
The same happens if the subordinate table does not exist when the buffer is flushed.

If the server is restarted abnormally, the data in the buffer is lost.

`FINAL` and `SAMPLE` do not work correctly for Buffer tables. These conditions are passed to the destination table but are not used for processing data in the buffer. If these features are required, we recommend only using the Buffer table for writing while reading from the destination table.

When adding data to a Buffer table, one of the buffers is locked. This causes delays if a read operation is simultaneously being performed from the table.

Data that is inserted into a Buffer table may end up in the subordinate table in a different order and in different blocks. Because of this, a Buffer table is difficult to use for writing to a CollapsingMergeTree correctly. To avoid problems, you can set `num_layers` to 1.

If the destination table is replicated, some expected characteristics of replicated tables are lost when writing to a Buffer table. The random changes to the order of rows and sizes of data parts cause data deduplication to quit working, which means it is not possible to have a reliable 'exactly once' write to replicated tables.

Due to these disadvantages, we can only recommend using a Buffer table in rare cases.

A Buffer table is used when too many INSERTs are received from a large number of servers over a unit of time, and data can't be buffered before insertion, which means the INSERTs can't run fast enough.

Note that it does not make sense to insert data one row at a time, even for Buffer tables. This will only produce a speed of a few thousand rows per second while inserting larger blocks of data can produce over a million rows per second.
)DOCS_MD",
        .syntax = "ENGINE = Buffer(database, table, num_buckets, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes[, flush_time, flush_rows, flush_bytes])"});
}

}

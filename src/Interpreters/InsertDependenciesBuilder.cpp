#include <Interpreters/InsertDependenciesBuilder.h>
#include <Storages/StreamingSQLSecurity.h>

#include <optional>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/capInsertBlockSizeBytesToMemoryLimit.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Access/Common/AccessFlags.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Processors/ForkProcessor.h>
#include <Processors/ISink.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/ApplySquashingTransform.h>
#include <Processors/Transforms/ShrinkColumnsTransform.h>
#include <Processors/Transforms/RemovingSparseTransform.h>
#include <Processors/Transforms/RemovingReplicatedColumnsTransform.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageBuffer.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageValues.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/QueryViewsLog.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InsertDeduplication.h>
#include <Parsers/StorageID.h>
#include <Interpreters/StorageIDMaybeEmpty.h>
#include <Interpreters/Context.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Processors/Transforms/CountingTransform.h>
#include <Processors/Transforms/PlanSquashingTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/CheckConstraintsTransform.h>
#include <Processors/Transforms/CopyTransform.h>
#include <Processors/Transforms/NestedElementsValidationTransform.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Chunk.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Formats/FormatFactory.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <QueryPipeline/Chain.h>
#include <QueryPipeline/Pipe.h>

#include <IO/Progress.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>

#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/ThreadStatus.h>
#include <Common/ProfileEvents.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/logger_useful.h>
#include <Core/DeduplicateInsert.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotStore.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Names.h>
#include <Core/Block.h>
#include <Core/LogsLevel.h>
#include <Core/Settings.h>

#include <base/UUID.h>
#include <base/scope_guard.h>
#include <base/defines.h>

#include <algorithm>
#include <atomic>
#include <exception>
#include <memory>
#include <unordered_map>
#include <vector>
#include <iterator>

namespace ProfileEvents
{
    extern const Event InsertQueriesWithSubqueries;
    extern const Event QueriesWithSubqueries;
    extern const Event SelectedRows;
    extern const Event SelectedBytes;
    extern const Event InsertedRows;
    extern const Event InsertedBytes;
}


namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool use_strict_insert_block_limits;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsFloat shrink_over_allocated_columns_min_waste_ratio;
    extern const SettingsUInt64 shrink_over_allocated_columns_min_waste_bytes;
    extern const SettingsBool deduplicate_blocks_in_dependent_materialized_views;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 min_insert_block_size_rows_for_materialized_views;
    extern const SettingsUInt64 min_insert_block_size_bytes_for_materialized_views;
    extern const SettingsBool ignore_materialized_views_with_dropped_target_table;
    extern const SettingsBool distributed_foreground_insert;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsBool insert_null_as_default;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsMilliseconds log_queries_min_query_duration_ms;
    extern const SettingsLogQueriesType log_queries_min_type;
    extern const SettingsBool log_query_settings;
    extern const SettingsBool log_query_views;
    extern const SettingsBool log_queries;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsBool log_profile_events;
    extern const SettingsBool calculate_text_stack_trace;
    extern const SettingsBool use_async_executor_for_materialized_views;
    extern const SettingsBool materialized_views_ignore_errors;
    extern const SettingsBool materialized_views_squash_parallel_inserts;
    extern const SettingsBool parallel_view_processing;
    extern const SettingsBool prefer_localhost_replica;
    extern const SettingsUInt64 insert_shard_id;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool asterisk_include_virtual_columns;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsUInt64 non_replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_DEEP_RECURSION;
}

/// Maximum length of a chain of forwarding storages (`MaterializedView` -> `Alias` -> ...) the probes
/// below are willing to follow. A longer chain (or a cycle of aliases) fails closed.
static constexpr size_t max_insert_forwarding_depth = 16;

namespace
{
/// True when `target` is an Enum that contains `source` with the same in-memory width, i.e. `source`
/// is a narrower Enum whose members are a subset of `target`. This mirrors the compatibility that
/// StorageInMemoryMetadata::check allows but that is not type equality.
bool isWidenedEnumTarget(const IDataType & target, const IDataType & source)
{
    if (const auto * enum_type = dynamic_cast<const IDataTypeEnum *>(&target))
        return enum_type->contains(source) && enum_type->getMaximumSizeOfValueInMemory() == source.getMaximumSizeOfValueInMemory();
    return false;
}

/// Return the input columns with only the Enum-widening ones retyped to their target. That pair is
/// the single case the metadata check accepts as compatible while the column keeps its narrow type,
/// so it must be converted here or the chain trips the structure-equality check at the sink. Every
/// other pair is left untouched, so genuine mismatches still raise TYPE_MISMATCH at the check and a
/// Nullable column feeding a non-Nullable one under insert_null_as_default is still defaulted by the
/// defaults step (which needs it to stay Nullable).
ColumnsWithTypeAndName mapWidenedEnumColumnsToTargetTypes(const Block & input, const Block & output)
{
    const auto & dst = output.getColumnsWithTypeAndName();
    NameToIndexMap name_to_index_dst_map;
    for (size_t i = 0; i < dst.size(); ++i)
        name_to_index_dst_map[dst[i].name] = i;

    ColumnsWithTypeAndName result;
    for (const auto & column : input.getColumnsWithTypeAndName())
    {
        auto it = name_to_index_dst_map.find(column.name);
        if (it != name_to_index_dst_map.end() && isWidenedEnumTarget(*dst[it->second].type, *column.type))
            result.push_back(dst[it->second]);
        else
            result.push_back(column);
    }
    return result;
}

/// Dependent views are bound to the name of their source: keep the name the insert resolved its table by.
StorageID getInsertTableID(const StoragePtr & table, const ASTPtr & query)
{
    auto table_id = table->getStorageID();
    const auto * insert = query ? query->as<ASTInsertQuery>() : nullptr;
    if (!insert || insert->table_function || insert->table_id.database_name.empty() || insert->table_id.table_name.empty())
        return table_id;
    return StorageID(insert->table_id.database_name, insert->table_id.table_name, table_id.uuid);
}

/// The table that an `Alias` finally writes to decides: its nested INSERT checks the sizes again.
bool sharesNestedOffsets(const StoragePtr & storage, size_t depth = 0)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    if (auto alias = castStorage<StorageAlias>(storage, DeferredTable::Load))
    {
        auto target = alias->tryGetTargetTable();
        return !target || sharesNestedOffsets(target, depth + 1);
    }
    if (auto materialized_view = castStorage<StorageMaterializedView>(storage, DeferredTable::Load))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || sharesNestedOffsets(target, depth + 1);
    }

    auto merge_tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    return !merge_tree || (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];
}
}


class ViewErrorsRegistry
{
    template <class T>
    class SetOnce
    {
    private:
        std::atomic_flag is_set;
        T value;
    public:
        bool set(T value_)
        {
            if (is_set.test_and_set())
                return false;

            value = std::move(value_);
            return true;
        }
        [[nodiscard]] bool isSet() const
        {
            return is_set.test();
        }
        [[nodiscard]] T get() const
        {
            if (is_set.test())
                return value;
            return T{};
        }
    };

public:
    class ViewErrors
    {
        std::atomic_size_t finalizers_count = 0;

    public:
        SetOnce<std::exception_ptr> external_exception;
        SetOnce<std::exception_ptr> current_exception;

        void registerFinalizer()
        {
            finalizers_count.fetch_add(1);
        }

        bool needLogQueryView()
        {
            return finalizers_count.fetch_sub(1) == 1;
        }
    };

private:
    using MapIdViewExceptions = std::unordered_map<StorageIDMaybeEmpty, ViewErrors, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;
    MapIdViewExceptions view_errors;

public:
    SetOnce<std::exception_ptr> global_exception;

    void init(const StorageIDMaybeEmpty & view_id)
    {
        view_errors.try_emplace(view_id);
    }

    [[nodiscard]] const ViewErrors & getErrors(const StorageIDMaybeEmpty & view_id) const
    {
        return view_errors.at(view_id);
    }

    ViewErrors & getErrors(const StorageIDMaybeEmpty & view_id)
    {
        return view_errors.at(view_id);
    }

    [[nodiscard]] std::exception_ptr getFinalError(const StorageIDMaybeEmpty & view_id, bool ignore_global) const
    {
        const auto & errors = getErrors(view_id);
        if (auto e = errors.current_exception.get())
            return e;
        if (auto e = errors.external_exception.get())
            return e;
        if (!ignore_global)
            return global_exception.get();
        return nullptr;
    }
};


static std::exception_ptr addStorageToException(std::exception_ptr ptr, const StorageID & storage)
{
    try
    {
        std::rethrow_exception(ptr);
    }
    catch (DB::Exception & exception)
    {
        // we have to make a copy of exception here,
        // because the original exception is multiplied by CopyTransform
        // it should not be modified anywhere to avoid concurrant modification
        auto patch = DB::Exception(exception);
        patch.addMessage("while pushing to view {}", storage.getNameForLogs());
        return std::make_exception_ptr(std::move(patch));
    }
    catch (const std::exception &)
    {
        return ptr;
    }
}


class BeginingViewsTransform final : public ISimpleTransform
{
public:
    explicit BeginingViewsTransform(SharedHeader header)
        : ISimpleTransform(header, header, false)
    {}

    String getName() const override { return "BeginingViewsTransform"; }

    void transform(Chunk &) override { /* no op */ }

    struct ExternalException
    {
        std::exception_ptr origin_exception;
    };

    void transform(std::exception_ptr & e) override
    {
        e = std::make_exception_ptr(ExternalException{e});
    }
};


class FinalizingViewsTransform final : public IProcessor
{
    static InputPorts initPorts(Blocks headers)
    {
        InputPorts res;
        for (auto & header : headers)
            res.emplace_back(std::move(header));
        return res;
    }

public:
    FinalizingViewsTransform(Blocks headers, std::vector<StorageID> views, InsertDependenciesBuilder::ConstPtr insert_dependencies_, ViewErrorsRegistryPtr views_error_registry_)
        : IProcessor(initPorts(std::move(headers)), {Block()})
        , output(outputs.front())
        , insert_dependencies(insert_dependencies_)
        , views_error_registry(views_error_registry_)
    {
        chassert(inputs.size() == views.size());

        statuses.reserve(views.size());
        for (auto & view_id : views)
        {
            views_error_registry->getErrors(view_id).registerFinalizer();

            statuses.emplace_back(std::move(view_id));
        }
    }

    String getName() const override { return "FinalizingViewsTransform"; }

    Status prepare() override
    {
        if (output.isFinished())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot finalize views because output port is finished");
        if (!output.canPush())
            return Status::PortFull;

        size_t num_finished = 0;
        size_t i = 0;
        for (auto & input : inputs)
        {
            auto pos = i;
            ++i;

            auto & status = statuses[pos];

            if (input.isFinished())
            {
                ++num_finished;
                status.is_finished = true;
                continue;
            }

            input.setNeeded();
            if (!input.hasData())
                continue;

            auto data = input.pullData();

            if (!data.exception)
                continue;

            auto & view_errors = views_error_registry->getErrors(status.view_id);

            auto [is_external, original_exception] = unwrapExternalException(data.exception);

            if (is_external)
            {
                view_errors.external_exception.set(original_exception);

                output.pushException(original_exception);
                return Status::PortFull;
            }

            auto exception_with_storage = addStorageToException(original_exception, status.view_id);

            views_error_registry->global_exception.set(exception_with_storage);
            if (!view_errors.current_exception.set(exception_with_storage))
                continue;

            if (!insert_dependencies->materialized_views_ignore_errors)
            {
                output.pushException(exception_with_storage);
                return Status::PortFull;
            }

            tryLogException(
                exception_with_storage,
                getLogger("FinalizingViewsTransform"),
                "Cannot push to the storage. Error is ignored because the setting materialized_views_ignore_errors is enabled.",
                LogsLevel::warning);

            input.setNeeded();
            return Status::NeedData;
        }

        if (num_finished == inputs.size())
        {
            output.finish();
            return Status::Finished;
        }

        return Status::NeedData;
    }

    void writeViewLogs()
    {
        for (auto & status : statuses)
        {
            auto & errors = views_error_registry->getErrors(status.view_id);

            if (!errors.needLogQueryView())
                continue;

            if (insert_dependencies->materialized_views_ignore_errors)
            {
                if (status.is_finished)
                {
                    insert_dependencies->logQueryView(status.view_id, views_error_registry->getFinalError(status.view_id, /*ignore_global*/ true));
                }
                else
                {
                    insert_dependencies->logQueryView(status.view_id, views_error_registry->getFinalError(status.view_id, /*ignore_global*/ false));
                }
            }
            else
            {
                insert_dependencies->logQueryView(status.view_id, views_error_registry->getFinalError(status.view_id, /*ignore_global*/ false));
            }
        }
        statuses.clear();
    }

    void work() override { /* no op */ }

    ~FinalizingViewsTransform() override
    {
        try
        {
            writeViewLogs();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    struct ViewStatus
    {
        explicit ViewStatus(StorageID view_id_)
            : view_id(std::move(view_id_))
        {}

        StorageID view_id;
        bool is_finished = false;
    };

    static std::pair<bool, std::exception_ptr> unwrapExternalException(std::exception_ptr & e)
    {
        try
        {
            std::rethrow_exception(e);
        }
        catch (BeginingViewsTransform::ExternalException & wrapped)
        {
            return {true, wrapped.origin_exception};
        }
        catch (...) // Ok: exception is not wrapped, return as-is
        {
            return {false, e};
        }
    }

    OutputPort & output;

    InsertDependenciesBuilder::ConstPtr insert_dependencies;
    ViewErrorsRegistryPtr views_error_registry;
    std::vector<ViewStatus> statuses;
};


/// Whether a `SETTINGS` clause changes a setting that makes the query read columns which its text does not name.
static bool changesSettingsThatAddReads(const IAST & ast)
{
    if (const auto * set_query = ast.as<ASTSetQuery>())
        for (std::string_view name : {"asterisk_include_virtual_columns", "additional_table_filters", "profile"})
            if (set_query->changes.tryGet(name))
                return true;

    return std::ranges::any_of(ast.children, [](const ASTPtr & child) { return changesSettingsThatAddReads(*child); });
}


/// Returns the names from `supplied` that `target` stores. The other ones are dropped silently by the conversion in
/// front of the target (see `allow_materialized_view_with_bad_select`), and an ALIAS column has no storage.
static Names columnsStoredBy(const ColumnsDescription & target, const Names & supplied)
{
    Names stored;
    for (const auto & name : supplied)
        if (target.hasNotAlias(name))
            stored.push_back(name);
    return stored;
}


/// For source chunk, execute view query over it.
template <typename Executor>
class ExecutingInnerQueryFromViewTransform final : public ExceptionKeepingTransform
{
public:
    ExecutingInnerQueryFromViewTransform(
        SharedHeader input_header, SharedHeader output_header,
        ASTPtr select_query_,
        StorageID source_id_, StoragePtr source_storage_, StorageMetadataPtr source_metadata_,
        StorageID view_id_, StoragePtr view_storage_, StorageMetadataPtr view_metadata_,
        StorageID inner_id_, StoragePtr inner_storage_, StorageMetadataPtr inner_metadata_,
        ContextPtr context_,
        ContextMutablePtr query_context_,
        std::shared_ptr<const NameSet> skipped_source_columns_,
        bool async_insert_,
        bool deduplicate_blocks_in_view_)
        : ExceptionKeepingTransform(std::move(input_header), std::move(output_header))
        , select_query(select_query_)
        , source_id(std::move(source_id_))
        , source_metadata(source_metadata_)
        , source_storage(source_storage_)
        , view_id(std::move(view_id_))
        , view_metadata(view_metadata_)
        , view_storage(view_storage_)
        , inner_id(std::move(inner_id_))
        , inner_metadata(inner_metadata_)
        , inner_storage(inner_storage_)
        , context(context_)
        , query_context(query_context_)
        , skipped_source_columns(std::move(skipped_source_columns_))
        , async_insert(async_insert_)
        , deduplicate_blocks_in_view(deduplicate_blocks_in_view_)
    {
    }

    String getName() const override { return "ExecutingInnerQueryFromView"; }

protected:
    void onConsume(Chunk chunk) override
    {
        auto block = getInputPort().getHeader().cloneWithColumns(chunk.detachColumns());
        state.emplace(process(std::move(block), std::move(chunk.getChunkInfos())));
    }

    GenerateResult onGenerate() override
    {
        GenerateResult res;
        if (!state.has_value())
            return res;

        res.is_done = false;
        while (!res.is_done)
        {
            res.is_done = !state->executor.pull(res.chunk);
            if (res.chunk)
                break;
        }

        if (res.is_done)
            state.reset();

        return res;
    }

private:
    ASTPtr select_query;
    StorageID source_id;
    StorageMetadataPtr source_metadata;
    StoragePtr source_storage;
    StorageID view_id;
    StorageMetadataPtr view_metadata;
    StoragePtr view_storage;
    StorageID inner_id;
    StorageMetadataPtr inner_metadata;
    StoragePtr inner_storage;
    ContextPtr context;
    ContextMutablePtr query_context;
    std::shared_ptr<const NameSet> skipped_source_columns; /// See `trySkipVirtualColumn`. Null if the source is not the inserted table.
    bool written_columns_recorded = false; // The columns are the same for every block, so they are recorded once.
    bool async_insert = false;
    bool deduplicate_blocks_in_view = false;

    struct State
    {
        QueryPipeline pipeline;
        Executor executor;

        explicit State(QueryPipeline pipeline_)
            : pipeline(std::move(pipeline_))
            , executor(pipeline)
        {
        }
    };

    /// Lists in the query log the target columns this view writes: the result columns of its SELECT that the target
    /// stores. They are known only after the SELECT is analyzed in `process`, so `observePath` cannot record them.
    /// The view itself is listed in `views`, not here.
    void recordWrittenColumns(const Names & select_columns)
    {
        if (!query_context || written_columns_recorded)
            return;

        query_context->addQueryAccessInfo(inner_id, columnsStoredBy(inner_metadata->getColumns(), select_columns));
        written_columns_recorded = true;
    }

    QueryPipeline process(Block data_block, Chunk::ChunkInfoCollection && chunk_infos)
    {
        /// We create a table with the same name as original table and the same alias columns,
        ///  but it will contain single block (that is INSERT-ed into main table).
        /// The interpreter will do processing of alias columns.
        auto local_context = Context::createCopy(context);

        /// A query that reads such a column after all, e.g. because of a new row policy, must fail and not see default values.
        if (skipped_source_columns)
            for (const auto & column : *skipped_source_columns)
                data_block.erase(column);

        local_context->addViewSource(std::make_shared<StorageValues>(
            source_id,
            source_metadata->getColumns(),
            std::move(data_block),
            source_metadata->virtuals));
        if (view_metadata->sql_security_type != SQLSecurityType::DEFINER && view_metadata->sql_security_type != SQLSecurityType::NONE)
            local_context->ignoreCallerFiltersForViewSource();

        QueryPipelineBuilder pipeline;

        {
            /// Mark this region to avoid counting the `QueryExecutionCounters` metrics several times:
            /// the pipeline is built again for every source block.
            QueryExecutionCounters::RepeatedPipelineBuildScope repeated_build_scope(view_id.getFullTableName());

            InterpreterSelectQueryAnalyzer interpreter(
                select_query, local_context, SelectQueryOptions().ignoreAccessCheck(), local_context->getViewSource());
            pipeline = interpreter.buildQueryPipeline();
        }

        /// Take the result columns of the SELECT before the conversion below replaces the header with the structure
        /// of the target, which adds the DEFAULT columns nobody supplied and drops the columns the target lacks.
        Names written_columns = pipeline.getHeader().getNames();

        pipeline.resize(1);
        pipeline.dropTotalsAndExtremes();

        bool insert_null_as_default = false;

        auto construct_columns_to_convert = [] (const ColumnsWithTypeAndName & src, const ColumnsWithTypeAndName & dst)
        {
            NameToIndexMap name_to_index_dst_map;
            for (size_t i = 0; i < dst.size(); ++i)
                name_to_index_dst_map[dst[i].name] = i;

            ColumnsWithTypeAndName result;
            for (const auto & column : src)
            {
                if (name_to_index_dst_map.contains(column.name))
                    result.push_back(dst[name_to_index_dst_map[column.name]]);
                else
                    result.push_back(column);
            }
            return result;
        };

        auto build_conversion = [&] (const Block & input, StorageMetadataPtr result_metadata)
        {
            /// Some time input header contains lesser columns than result header,
            /// and we need to convert types of input columns to match result header.
            /// But at converting stage we have to only convert types of columns that are present in input header,
            /// so we construct a list of columns to convert which contains only columns that are present in input header.
            /// The additional columns that are present in result header are added later by `addMissingDefaults` function.
            /// Also adding_missing_defaults_dag would require access to the subcolumns, so we extract them before adding defaults.
            /// As a result, the order of actions is mattered and it is:
            /// - convert types of columns that are present in input header
            /// - extract subcolumns that are require for adding defaults
            /// - add missing defaults for columns that are present in result header but not in input header
            /// The defaults below read the `EPHEMERAL` columns too, so they are converted to their declared types as well.
            ColumnsWithTypeAndName target_columns;
            for (const auto & column : result_metadata->getColumns().get(GetColumnsOptions::AllPhysicalAndEphemeral))
                target_columns.emplace_back(column.type->createColumn(), column.type, column.name);
            auto to_convert = construct_columns_to_convert(input.getColumnsWithTypeAndName(), target_columns);

            auto converting_types_dag = ActionsDAG::makeConvertingActions(
                input.getColumnsWithTypeAndName(),
                to_convert,
                ActionsDAG::MatchColumnsMode::Name,
                local_context);

            auto adding_missing_defaults_dag = addMissingDefaults(
                Block(to_convert),
                result_metadata->getSampleBlock().getNamesAndTypesList(),
                result_metadata->getColumns(),
                local_context,
                insert_null_as_default,
                sharesNestedOffsets(inner_storage),
                /*nested_sizes_from_defaults=*/ true);

            auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(
                Block(to_convert),
                adding_missing_defaults_dag.getRequiredColumnsNames(),
                local_context,
                &result_metadata->getColumns());

            return ActionsDAG::merge(
                std::move(converting_types_dag),
                ActionsDAG::merge(
                     std::move(extracting_subcolumns_dag), std::move(adding_missing_defaults_dag)));
        };

        pipeline.addTransform(std::make_shared<ExpressionTransform>(
            pipeline.getSharedHeader(),
            std::make_shared<ExpressionActions>(
                build_conversion(
                    pipeline.getHeader(),
                    inner_metadata))));

        inner_metadata->check(pipeline.getHeader());

        recordWrittenColumns(written_columns);

        const auto & settings = context->getSettingsRef();
        bool squash_with_strict_limits = settings[Setting::use_strict_insert_block_limits] && !async_insert;
        /// Squashing is needed here because the materialized view query can generate a lot of blocks
        /// even when only one block is inserted into the parent table (e.g. if the query is a GROUP BY
        /// and two-level aggregation is triggered).
        /// Deduplication of async inserts supports only one view block per source block
        /// (see `DeduplicationInfo::setViewBlockNumber`), so in that case the whole view output
        /// is squashed into one block: unreachable minimums make the squashing emit only on finish.
        /// Below the minimums the result is the same single block anyway. The memory cap is not applied
        /// either: splitting would only turn the insert into a `NOT_IMPLEMENTED` failure, so a view output
        /// that does not fit is left to the memory limits of the query and the server.
        bool squash_into_single_block = async_insert && deduplicate_blocks_in_view;
        pipeline.addTransform(std::make_shared<SquashingTransform>(
            pipeline.getSharedHeader(),
            squash_into_single_block ? std::numeric_limits<size_t>::max() : settings[Setting::min_insert_block_size_rows],
            squash_into_single_block ? std::numeric_limits<size_t>::max()
                                     : capInsertBlockSizeBytesToMemoryLimit(settings[Setting::min_insert_block_size_bytes], settings),
            settings[Setting::max_insert_block_size],
            settings[Setting::max_insert_block_size_bytes],
            squash_with_strict_limits)
        );

        pipeline.addTransform(std::make_shared<RestoreChunkInfosTransform>(std::move(chunk_infos), pipeline.getSharedHeader()));

        pipeline.addTransform(std::make_shared<UpdateDeduplicationInfoWithViewIDTransform>(view_id, pipeline.getSharedHeader()));

        return QueryPipelineBuilder::getPipeline(std::move(pipeline));
    }

    std::optional<State> state;
};


namespace
{

/// The local table a `DistributedSink` writes into for the local shards through nested INSERTs with a copy of
/// `context` (see `DistributedSink::writeToLocal` and `DistributedSink::runWritingJob`), or null if it writes
/// into no local shard. A target given by a table function is rejected by `StorageDistributed::write`.
StoragePtr tryGetDistributedLocalTarget(const StorageDistributed & distributed, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    const auto cluster = distributed.getCluster();
    if (!settings[Setting::prefer_localhost_replica] || distributed.getRemoteTableName().empty() || cluster->getLocalShardCount() == 0)
        return nullptr;

    /// With `insert_shard_id` only the jobs of that shard are created (see `DistributedSink::writeSync`), so nothing
    /// is written locally unless that very shard is local. A shard that does not exist is rejected by
    /// `StorageDistributed::write`.
    if (const UInt64 shard_id = settings[Setting::insert_shard_id])
    {
        const auto & shards_info = cluster->getShardsInfo();
        if (shard_id > shards_info.size() || !shards_info[shard_id - 1].isLocal())
            return nullptr;
    }

    auto local_database = distributed.getRemoteDatabaseName();
    if (local_database.empty())
        local_database = context->getCurrentDatabase();
    return DatabaseCatalog::instance().tryGetTable(StorageID(local_database, distributed.getRemoteTableName()), context);
}

/// Whether `context` may insert into `storage` the columns a nested INSERT writes into it: `insert_columns` (those
/// of them the table has, see `StorageBuffer::writeBlockToDestination`), or every insertable column of the table if
/// null - a write that lists no columns writes all of them, and a materialized view checks all of them as well, see
/// `InsertDependenciesBuilder::observePath`. Every one of these columns must be granted, as the nested INSERT checks
/// them (see `InterpreterInsertQuery::buildInsertPipeline` and `StorageMaterializedView::write`): a grant on some
/// other column of the table does not let the write through, so it must not let the check through either.
bool canInsertIntoColumns(const IStorage & storage, const ContextPtr & context, const Names * insert_columns)
{
    const auto storage_id = storage.getStorageID();
    const auto access = context->getAccess();
    if (access->isGranted(AccessType::INSERT, storage_id.getDatabaseName(), storage_id.getTableName()))
        return true;

    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    const auto & columns = metadata->getColumns();
    Names required;
    if (insert_columns)
    {
        for (const auto & name : *insert_columns)
            if (columns.has(name))
                required.push_back(name);
    }
    else
    {
        for (const auto & column : columns.getInsertable())
            required.push_back(column.name);
    }

    if (required.empty())
        return false;
    for (const auto & name : required)
        if (!access->isGranted(AccessType::INSERT, storage_id.getDatabaseName(), storage_id.getTableName(), name))
            return false;
    return true;
}

/// Where a deferred pre-write check registered by `registerHiddenPreWriteChecks` comes from.
struct HiddenCheckOrigin
{
    /// The table the nested INSERT of the forwarding sink writes into, see `SinkToStorage::HiddenPreWriteCheck`.
    StorageID forwarded_to;
    /// The forwarding storage whose sink enforces the check: the storage of the outer forwarding sink, or the
    /// last `Buffer` on the way to the table of the check.
    StoragePtr enforced_by;
    /// Whether the outer forwarding sink enforces the check, i.e. there is no `Buffer` on the way.
    bool enforced_here = true;
};

void registerHiddenPreWriteChecks(
    const StoragePtr & storage,
    const ContextPtr & context,
    const InsertStartGatesPtr & gates,
    const HiddenCheckOrigin & origin,
    size_t depth,
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result,
    bool follow_dependent_views = true,
    const Names * insert_columns = nullptr,
    std::optional<bool> nested_insert_ignores_view_errors = std::nullopt);

/// The columns a forwarding storage lists in the nested INSERT into the table behind it. A `Buffer` writes the blocks
/// of its own structure (see `StorageBuffer::writeBlockToDestination`), and a `Distributed` table sends its own columns
/// to the local shards (see `StorageDistributed::write`).
Names getForwardedColumns(const IStorage & storage, const ContextPtr & context, bool allow_materialized)
{
    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    return allow_materialized ? metadata->getSampleBlock().getNames() : metadata->getSampleBlockNonMaterialized().getNames();
}

/// The kinds of the target tables a nested INSERT into `time_series` writes into. `insert_columns` are the columns that
/// INSERT lists, null if it lists none - it writes all the columns then. The `TimeSeriesSink` of the nested INSERT
/// creates the pipelines only of these targets, so the checks of the other targets must not be registered: their failure
/// would reject a write that never touches them.
std::vector<ViewTarget::Kind> getTimeSeriesInsertTargetKinds(
    const StorageTimeSeries & time_series, const ContextPtr & context, const Names * insert_columns)
{
    Names columns;
    if (insert_columns)
    {
        /// Only the columns of the table are written, see `StorageBuffer::writeBlockToDestination`. A forwarding storage
        /// with none of them writes nothing into the table.
        const auto metadata = time_series.getInMemoryMetadataPtr(context, false);
        for (const auto & name : *insert_columns)
            if (metadata->getColumns().has(name))
                columns.push_back(name);
        if (columns.empty())
            return {};
    }

    const auto targets = time_series.getInsertTargets(columns);
    std::vector<ViewTarget::Kind> kinds;
    for (auto kind : StorageTimeSeries::getTargetKinds())
        if (time_series.hasTarget(kind) && targets.contains(kind))
            kinds.push_back(kind);
    return kinds;
}

/// The table a write into `storage` ends in: an `AliasSink` writes through a nested INSERT into the target of the
/// alias, with the same context, so a chain of `Alias` tables is followed to the table behind it. `storage` itself
/// has been authorized already; every following hop is authorized with `context`, as the nested INSERT does. Null if
/// the chain cannot be resolved or the context may not insert into a table on the way: the nested INSERT fails then
/// before writing anything.
StoragePtr resolveAliasWriteTarget(StoragePtr storage, const ContextPtr & context)
{
    for (size_t depth = 0; storage && depth <= max_insert_forwarding_depth; ++depth)
    {
        const auto * alias = dynamic_cast<const StorageAlias *>(storage.get());
        if (!alias)
            return storage;
        storage = alias->tryGetTargetTable();
        if (storage && !canInsertIntoColumns(*storage, context, /* insert_columns= */ nullptr))
            return nullptr;
    }
    return nullptr;
}

/// Registers the isolated `Too many parts` check of the branch of `view` - a materialized view whose errors are
/// ignored - that writes into `write_target` with `context`, see `InsertStartGate::Check::enforced_by`. `enforced_here`
/// tells whether the sink collecting the check rethrows its failure itself (`AliasSink`) or leaves it to the sink the
/// nested INSERT creates for the view.
void registerIsolatedViewPreWriteCheck(
    const StoragePtr & write_target,
    const StoragePtr & view,
    const ContextPtr & context,
    const InsertStartGatesPtr & gates,
    const StorageID & forwarded_to,
    bool enforced_here,
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result)
{
    const auto * merge_tree = castStorage<MergeTreeData>(write_target, DeferredTable::Load).get();
    if (!merge_tree)
        return;

    auto outcome = std::make_shared<InsertStartGate::DeferredOutcome>();
    auto gate = gates->get(write_target->getStorageID(), write_target);
    gate->addCheck({context, merge_tree->makeTooManyPartsCheck(context), /*deferred=*/ nullptr, view, outcome,
                    /*enforced_later=*/ false, MergeTreeData::getTooManyPartsLimits(context)});
    result.push_back({forwarded_to, std::move(gate), std::move(outcome), enforced_here});
}

/// Records the current exception, thrown while the deferred pre-write checks of a hidden write were being
/// prepared (e.g. the definer of a view behind the forwarding sink cannot be resolved), as the outcome of a
/// deferred check: the pipeline is still built, and the sink enforcing it rethrows the failure only before it
/// actually writes through the nested INSERT, which would fail the same way.
void deferHiddenPreWriteCheckFailure(const HiddenCheckOrigin & origin, VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result)
{
    auto outcome = std::make_shared<InsertStartGate::DeferredOutcome>();
    outcome->exception = std::current_exception();
    result.push_back({origin.forwarded_to, /* gate= */ nullptr, std::move(outcome), origin.enforced_here});
}

/// Registers the deferred pre-write checks of the materialized views depending on `storage`, which the
/// nested INSERT into `storage` (running with `context`) expands only during the execution. A view
/// runs with its own `SQL SECURITY` context, as in `InsertDependenciesBuilder::createSelectInsertContext`.
/// `ignore_errors` is `materialized_views_ignore_errors` of the nested INSERT that expands the views: its
/// `InsertDependenciesBuilder` samples the setting once, from the context of that INSERT, and applies it to
/// every view of the cascade, whatever the `SQL SECURITY` contexts of the views on the way say.
void registerHiddenDependentViewsPreWriteChecks(
    const StoragePtr & storage,
    const ContextPtr & context,
    const InsertStartGatesPtr & gates,
    const HiddenCheckOrigin & origin,
    size_t depth,
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result,
    bool ignore_errors)
{
    /// The errors of the views (`Too many parts` included) are ignored by the nested INSERT, so their
    /// checks must not reject the write either. Still, a rejected view must not write: the check of the
    /// direct target of the view is registered as an isolated one, keyed by the view, and the sink the nested
    /// INSERT creates for the view observes its outcome, see `InsertStartGate::Check::enforced_by`. The same
    /// nested INSERT also runs the views depending on that target - the cascade of views - with the same error
    /// policy, and their sinks may be created after the decision as well, so their checks are registered the
    /// same way, and so are the views depending on the table behind an `Alias` the view writes into. A view writing
    /// into a `Buffer` (possibly behind an `Alias`) has the checks of the buffer's destination registered as enforced
    /// later by the `BufferSink`. The other writes further behind such a view (through another forwarding hop) are
    /// left to their own sinks.

    if (depth > max_insert_forwarding_depth)
        return;

    const auto storage_id = storage->getStorageID();
    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage_id))
    {
        try
        {
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get());
            if (!materialized_view)
                continue;

            auto view_metadata = view->getInMemoryMetadataPtr(context, false);
            /// A stale dependency is skipped by the nested INSERT as well, see `InsertDependenciesBuilder::observePath`.
            if (view_metadata->getSelectQuery().select_table_id != storage_id)
                continue;

            auto view_context = view_metadata->getSQLSecurityOverriddenContext(context);
            auto target = materialized_view->tryGetTargetTable();

            if (!ignore_errors)
            {
                /// The cascade of views continues in the same nested INSERT, with the same error policy.
                registerHiddenPreWriteChecks(
                    target, view_context, gates, origin, depth + 1, result,
                    /* follow_dependent_views= */ true, /* insert_columns= */ nullptr, ignore_errors);
                continue;
            }

            if (!target || !canInsertIntoColumns(*target, view_context, /* insert_columns= */ nullptr))
                continue;

            /// Not enforced by the forwarding sink: the sink of the view does it. When the target of the view is an
            /// `Alias`, that sink is an `AliasSink`, which observes the outcome of this check by the isolated check it
            /// registers for the table behind the alias, see `collectHiddenPreWriteChecks`.
            if (auto write_target = resolveAliasWriteTarget(target, view_context))
            {
                if (dynamic_cast<const StorageBuffer *>(write_target.get()))
                {
                    /// A `Buffer` writes into its destination with the limits of its own context, and the `BufferSink`
                    /// the nested INSERT creates for the view enforces them only when it actually writes there - possibly
                    /// after a looser sibling branch has made the decision. Its checks are registered in advance as for a
                    /// view whose errors are not ignored, enforced later by that sink, which observes their outcome, see
                    /// `InsertStartGate::Check::enforced_later`. Their failure rejects only the write of that sink, and
                    /// so only the branch of the view. The buffer and every hop to it have been authorized already.
                    /// Not enforced by the forwarding sink either: a failure to prepare them is left to the nested INSERT.
                    registerHiddenPreWriteChecks(
                        write_target, view_context, gates, HiddenCheckOrigin{origin.forwarded_to, write_target, /* enforced_here= */ false},
                        depth + 1, result, /* follow_dependent_views= */ false, /* insert_columns= */ nullptr, ignore_errors);
                }
                else
                {
                    registerIsolatedViewPreWriteCheck(
                        write_target, view, view_context, gates, origin.forwarded_to, /* enforced_here= */ false, result);
                }
            }

            /// The views depending on the target of the view, as in `registerHiddenPreWriteChecksImpl`. The target
            /// has been authorized with the context of the view above.
            if (!dynamic_cast<const StorageMaterializedView *>(target.get()) && !target->noPushingToViewsOnInserts())
                registerHiddenDependentViewsPreWriteChecks(target, view_context, gates, origin, depth + 1, result, ignore_errors);

            /// Behind an `Alias`, the `AliasSink` of the view runs one more nested INSERT into the table behind the
            /// alias, with the context of the view, and that INSERT expands the views depending on that table. Their
            /// sinks are created after the decision as well, so the isolated checks of these views are registered in
            /// advance too: a late isolated check observes only the outcome of a check of the same view registered
            /// before the decision. When that INSERT does not ignore the errors of its views, their failure fails it,
            /// and with it only the branch of the ignored view, so nothing is registered for them.
            if (view_context->getSettingsRef()[Setting::materialized_views_ignore_errors])
            {
                StoragePtr hop = target;
                for (size_t alias_depth = depth + 1;
                     dynamic_cast<const StorageAlias *>(hop.get()) && alias_depth <= max_insert_forwarding_depth;
                     ++alias_depth)
                {
                    hop = dynamic_cast<const StorageAlias &>(*hop).tryGetTargetTable();
                    if (!hop || !canInsertIntoColumns(*hop, view_context, /* insert_columns= */ nullptr))
                        break;
                    if (!dynamic_cast<const StorageMaterializedView *>(hop.get()) && !hop->noPushingToViewsOnInserts())
                        registerHiddenDependentViewsPreWriteChecks(
                            hop, view_context, gates, origin, alias_depth + 1, result, /* ignore_errors= */ true);
                }
            }
        }
        catch (...) // Ok: the error is deferred to the write, or ignored like the nested INSERT ignores it.
        {
            /// The nested INSERT skips a broken view under `materialized_views_ignore_errors`, see
            /// `InsertDependenciesBuilder::collectAllDependencies`, so the view writes nothing.
            if (ignore_errors)
                continue;
            /// Otherwise the nested INSERT fails the same way, but only when it actually runs - a `Buffer` may
            /// only keep the rows in memory - so the failure is enforced only before the hidden write.
            deferHiddenPreWriteCheckFailure(origin, result);
        }
    }
}

/// Registers the deferred pre-write checks of the tables a nested INSERT into `storage` writes into, see
/// `collectHiddenPreWriteChecks`. `context` is the context the nested INSERT runs with. The dependent
/// views of `storage` are followed as well, unless `storage` is only the nested storage of a proxy whose
/// dependent views have already been followed.
void registerHiddenPreWriteChecksImpl(
    const StoragePtr & storage,
    const ContextPtr & context,
    const InsertStartGatesPtr & gates,
    const HiddenCheckOrigin & origin,
    size_t depth,
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result,
    bool follow_dependent_views,
    const Names * insert_columns,
    std::optional<bool> nested_insert_ignores_view_errors)
{
    if (!storage || depth > max_insert_forwarding_depth)
        return;

    /// `materialized_views_ignore_errors` of the nested INSERT this write belongs to. It is passed along the
    /// writes the same INSERT performs (into a dependent view, a `MaterializedView`, the nested storage of a
    /// proxy), and sampled from `context` where a forwarding storage starts a new nested INSERT with it.
    const bool ignore_view_errors = nested_insert_ignores_view_errors.value_or(
        context->getSettingsRef()[Setting::materialized_views_ignore_errors]);

    /// The checks run before the nested INSERTs check the access rights, and their failure tells the number
    /// and the sizes of the parts of the table. So every insertion boundary on the way is authorized with the
    /// context the write arrives with, before the dependent views of the storage are followed or the walk
    /// switches to the `SQL SECURITY` context of a view: nothing is registered behind a storage the context
    /// may not insert the written columns into, see `canInsertIntoColumns`. The nested INSERT into such a
    /// storage fails with `ACCESS_DENIED` before writing anything. The nested storage of a proxy is not an
    /// insertion boundary of its own: the proxy has been authorized already.
    if (follow_dependent_views && !canInsertIntoColumns(*storage, context, insert_columns))
        return;

    /// A storage that does not push the inserted rows to its dependent views (`Kafka`, `NATS`, `RabbitMQ`) runs
    /// them only when it consumes the rows, in a separate write, so the nested INSERT does not reach them,
    /// see `InsertDependenciesBuilder::createChainWithDependencies`.
    ///
    /// A `MaterializedView` that is inserted into directly only passes the rows to its target table: the nested
    /// INSERT expands the dependent views of that target (they are followed below), but not the views reading
    /// from the materialized view itself, see `InsertDependenciesBuilder::collectAllDependencies`. Such views
    /// write nothing, so their checks must not be registered either.
    const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get());
    if (follow_dependent_views && !materialized_view && !storage->noPushingToViewsOnInserts())
        registerHiddenDependentViewsPreWriteChecks(storage, context, gates, origin, depth, result, ignore_view_errors);

    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        registerHiddenPreWriteChecks(alias->tryGetTargetTable(), context, gates, origin, depth + 1, result);
        return;
    }
    if (const auto * buffer = dynamic_cast<const StorageBuffer *>(storage.get()))
    {
        /// The buffer may only keep the rows in memory, so the checks behind it are enforced by the `BufferSink`
        /// of the nested INSERT into the buffer, when it writes into the destination, and not by the outer
        /// sink. It registers the same checks once more, and observes their outcome if the decision has been
        /// made by then, see `InsertStartGate::addCheck`.
        const auto destination_context = buffer->getDestinationWriteContext(context);
        const auto buffer_columns = getForwardedColumns(*buffer, destination_context, /* allow_materialized= */ true);
        registerHiddenPreWriteChecks(
            buffer->getDestinationTable(),
            destination_context,
            gates,
            HiddenCheckOrigin{origin.forwarded_to, storage, /* enforced_here= */ false},
            depth + 1,
            result,
            /* follow_dependent_views= */ true,
            &buffer_columns);
        return;
    }
    if (const auto * time_series = dynamic_cast<const StorageTimeSeries *>(storage.get()))
    {
        for (auto kind : getTimeSeriesInsertTargetKinds(*time_series, context, insert_columns))
            registerHiddenPreWriteChecks(time_series->tryGetTargetTable(kind, context), context, gates, origin, depth + 1, result);
        return;
    }
    if (materialized_view)
    {
        /// `StorageMaterializedView::write` writes into the target table with the `SQL SECURITY` context of the view,
        /// passing the query, and so the columns it lists, through.
        auto view_metadata = storage->getInMemoryMetadataPtr(context, false);
        auto view_context = view_metadata->getSQLSecurityOverriddenContext(context);
        registerHiddenPreWriteChecks(
            materialized_view->tryGetTargetTable(), view_context, gates, origin, depth + 1, result,
            /* follow_dependent_views= */ true, insert_columns, ignore_view_errors);
        return;
    }
    if (const auto * distributed = dynamic_cast<const StorageDistributed *>(storage.get()))
    {
        const auto distributed_columns
            = getForwardedColumns(*distributed, context, context->getSettingsRef()[Setting::insert_allow_materialized_columns]);
        /// Whether a block reaches a local shard depends on the sharding key, so a write through the `Distributed` table
        /// may not touch the local table at all. The checks behind it are therefore enforced by the `DistributedSink`
        /// of the nested INSERT, right before it writes into a local shard (see `DistributedSink::runWritingJob` and
        /// `DistributedSink::writeToLocal`), and not by the outer forwarding sink, which would reject a write routed
        /// entirely to remote shards. Behind a `Buffer` the checks stay with the buffer: it is the one that writes.
        const HiddenCheckOrigin distributed_origin
            = origin.enforced_here ? HiddenCheckOrigin{origin.forwarded_to, storage, /* enforced_here= */ false} : origin;
        registerHiddenPreWriteChecks(
            tryGetDistributedLocalTarget(*distributed, context), context, gates, distributed_origin, depth + 1, result,
            /* follow_dependent_views= */ true, &distributed_columns);
        return;
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
    {
        /// The write into a proxy is the write into its nested storage, with the same columns.
        registerHiddenPreWriteChecks(
            proxy->getNested(), context, gates, origin, depth + 1, result, /* follow_dependent_views= */ false, insert_columns,
            ignore_view_errors);
        return;
    }

    if (const auto * merge_tree = castStorage<MergeTreeData>(storage, DeferredTable::Load).get())
    {
        auto outcome = std::make_shared<InsertStartGate::DeferredOutcome>();
        /// The gate is keyed the same way as the gates of the sinks the nested INSERT creates, see `createSink`.
        auto gate = gates->get(storage->getStorageID(), storage);
        gate->addCheck({context, merge_tree->makeTooManyPartsCheck(context), outcome, origin.enforced_by, /*isolated=*/ nullptr,
                        /*enforced_later=*/ !origin.enforced_here, MergeTreeData::getTooManyPartsLimits(context)});
        result.push_back({origin.forwarded_to, std::move(gate), std::move(outcome), origin.enforced_here});
    }
}

void registerHiddenPreWriteChecks(
    const StoragePtr & storage,
    const ContextPtr & context,
    const InsertStartGatesPtr & gates,
    const HiddenCheckOrigin & origin,
    size_t depth,
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> & result,
    bool follow_dependent_views,
    const Names * insert_columns,
    std::optional<bool> nested_insert_ignores_view_errors)
{
    try
    {
        registerHiddenPreWriteChecksImpl(
            storage, context, gates, origin, depth, result, follow_dependent_views, insert_columns, nested_insert_ignores_view_errors);
    }
    catch (...) // Ok: the error is deferred to the write, see `deferHiddenPreWriteCheckFailure`.
    {
        /// Recorded with the origin of this level: behind a `Buffer` it is enforced only when the buffer writes.
        deferHiddenPreWriteCheckFailure(origin, result);
    }
}

/// A sink that forwards the write through a nested INSERT - `AliasSink`, `BufferSink` (a direct write) and
/// `TimeSeriesSink` - creates the sinks of the tables behind it only during the execution, after a sibling
/// sink of the query writing into the same table may already have made the decision of its gate, so the
/// checks of these sinks, which may use different limits (e.g. the settings of the `Buffer`), would not
/// take part in it. Register their checks now, while the pipeline is being built, as deferred checks, and
/// return them for the forwarding sink to consult before it writes. The dependent materialized views of
/// the tables behind the forwarding sink are followed as well: their sinks are created by the nested
/// INSERT too. A `Distributed` sink writes into the local shards through nested INSERTs into the
/// underlying local table in the same way.
///
/// `isolated_view` is the materialized view whose branch the forwarding sink writes, if its errors are ignored
/// (`materialized_views_ignore_errors`), see `InsertStartGate::Check::isolated`.
VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> collectHiddenPreWriteChecks(
    const StoragePtr & storage, const ContextPtr & context, const InsertStartGatesPtr & gates, const StoragePtr & isolated_view)
{
    VectorWithMemoryTracking<SinkToStorage::HiddenPreWriteCheck> result;

    /// `insert_columns`: the columns the nested INSERT lists, see `getForwardedColumns`.
    auto add_forwarded_to = [&](const StoragePtr & target, const ContextPtr & target_context, const Names * insert_columns = nullptr)
    {
        if (target)
            registerHiddenPreWriteChecks(
                target, target_context, gates, HiddenCheckOrigin{target->getStorageID(), storage}, 1, result,
                /* follow_dependent_views= */ true, insert_columns);
    };

    /// The write into a proxy (e.g. a table created `AS remote(...)`, a `StorageTableFunctionProxy`) returns the
    /// sink of the nested storage, so the forwarding is that of the nested storage. The checks are still enforced
    /// by the sink of the proxy, which is that sink: `storage` stays the forwarding storage of the origin.
    StoragePtr forwarding = storage;
    for (size_t depth = 0; depth <= max_insert_forwarding_depth; ++depth)
    {
        const auto * proxy = dynamic_cast<const StorageProxy *>(forwarding.get());
        if (!proxy)
            break;
        forwarding = proxy->getNested();
    }

    if (const auto * alias = dynamic_cast<const StorageAlias *>(forwarding.get()))
    {
        add_forwarded_to(alias->tryGetTargetTable(), context);

        /// The sink of a view whose errors are ignored may be created by a nested INSERT after a looser sibling
        /// branch has made the decision of the gate of the table behind the alias. The checks above are not
        /// isolated and observe nothing then, so register the isolated check of the view: registered late, it
        /// observes the outcome of the check registered in advance for the view (see
        /// `registerHiddenDependentViewsPreWriteChecks`), and the `AliasSink` rethrows its failure before writing.
        const auto write_target = isolated_view ? resolveAliasWriteTarget(forwarding, context) : nullptr;
        if (write_target && write_target != forwarding)
            registerIsolatedViewPreWriteCheck(
                write_target, isolated_view, context, gates, write_target->getStorageID(), /* enforced_here= */ true, result);
    }
    else if (const auto * buffer = dynamic_cast<const StorageBuffer *>(forwarding.get()))
    {
        const auto destination_context = buffer->getDestinationWriteContext(context);
        const auto buffer_columns = getForwardedColumns(*buffer, destination_context, /* allow_materialized= */ true);
        add_forwarded_to(buffer->getDestinationTable(), destination_context, &buffer_columns);
    }
    else if (const auto * time_series = dynamic_cast<const StorageTimeSeries *>(forwarding.get()))
    {
        for (auto kind : StorageTimeSeries::getTargetKinds())
            if (time_series->hasTarget(kind))
                add_forwarded_to(time_series->tryGetTargetTable(kind, context), context);
    }
    else if (const auto * distributed = dynamic_cast<const StorageDistributed *>(forwarding.get()))
    {
        const auto distributed_columns
            = getForwardedColumns(*distributed, context, context->getSettingsRef()[Setting::insert_allow_materialized_columns]);
        add_forwarded_to(tryGetDistributedLocalTarget(*distributed, context), context, &distributed_columns);
    }

    return result;
}

}

/// A note on `TimeSeries` in the deduplication probes below. `StorageTimeSeries` does not override
/// `IStorage::supportsParallelInsert`, so today `all_sinks_support_parallel_insert` already collapses
/// the write fan-out of any insert whose graph reaches a `TimeSeries` table, and the probes cannot
/// change the outcome for it. They classify it anyway - it forwards the write through nested
/// `INSERT`s exactly like `Distributed` and `Buffer` do - so that the classification does not become
/// silently wrong if `StorageTimeSeries` ever starts supporting parallel inserts.

bool InsertDependenciesBuilder::storageDeduplicatesBlocksOnInsert(const StoragePtr & storage, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// MergeTree-family engines deduplicate inserted blocks when their (synchronous) deduplication
    /// window is enabled. This mirrors how `MergeTreeSink` / `ReplicatedMergeTreeSink` compute their
    /// own `deduplicate` flag.
    if (const auto * merge_tree = castStorage<MergeTreeData>(storage, DeferredTable::Load).get())
    {
        const auto merge_tree_settings = merge_tree->getSettings();
        if (storage->supportsReplication())
            return (*merge_tree_settings)[MergeTreeSetting::replicated_deduplication_window] != 0;
        return (*merge_tree_settings)[MergeTreeSetting::non_replicated_deduplication_window] > 0;
    }

    /// Some storages forward the write into another table, which may deduplicate. Follow the target
    /// where it is known locally (failing closed when it cannot be resolved) ...
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || storageDeduplicatesBlocksOnInsert(target, depth + 1);
    }
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || storageDeduplicatesBlocksOnInsert(target, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageDeduplicatesBlocksOnInsert(proxy->getNested(), depth + 1);

    /// ... and fail closed where the ultimate target is not cheaply known here: `Distributed` and
    /// `Buffer` forward the write through a separate (remote or background) `INSERT` that may end up
    /// in a deduplicating `MergeTree`, and a `TimeSeries` opens nested `INSERT`s into its inner
    /// `Tags` / `Samples` / `Metrics` tables (which are themselves usually `MergeTree`). A `Buffer`
    /// over a plain destination is the exception, see `bufferWriteIsInsensitiveToFanOut`.
    if (bufferWriteIsInsensitiveToFanOut(storage))
        return false;
    if (dynamic_cast<const StorageDistributed *>(storage.get()) || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// Other engines (`Memory`, `Null`, `Log`, object storages, ...) never consult the deduplication
    /// block ids, so a per-branch block-number collision introduced by the parallel write fan-out is
    /// harmless for them.
    return false;
}


bool InsertDependenciesBuilder::storageRebuildsDeduplicationIdsOnInsert(const StoragePtr & storage, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// `Distributed` / `Buffer` forward the data through a separate remote (or local / background)
    /// `INSERT`. That nested `INSERT` stamps the deduplication info from scratch, so its source block
    /// numbering restarts per sink branch even when this query stamps the numbers globally in the
    /// single-stream head of the pipeline, before the fan-out.
    ///
    /// `TimeSeries` does the same: `TimeSeriesSink::TargetPipeline::push` forwards a plain `Block` into
    /// the nested `INSERT`s of the inner `Tags` / `Samples` / `Metrics` tables, so the outer chunk's
    /// `ChunkInfos` (and with them the `DeduplicationInfo` stamped before the fan-out) are dropped and
    /// every nested `INSERT` restamps the source block numbers from scratch, per branch. Unlike for
    /// `Alias`, the chunk that reaches the inner sinks has not visited any view, so
    /// `AddDeduplicationInfoTransform` does restamp it.
    if (dynamic_cast<const StorageDistributed *>(storage.get())
        || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// `Alias` also executes a full nested `INSERT` query per sink (`AliasSink`), but that nested
    /// `INSERT` runs in this query's context and receives the chunk's `DeduplicationInfo` intact
    /// (`AliasSink` clones the chunk infos), and its `AddDeduplicationInfoTransform` restamps the
    /// source block number only when the info has not visited any view yet
    /// (`DeduplicationTokenTransforms.cpp`). A chunk stamped by this query's single-stream head
    /// already carries the root entry pushed by `setRootViewID`, so the global numbering survives the
    /// `Alias` hop and identical blocks on different branches keep distinct ids. A per-branch
    /// numbering arises only under `use_strict_insert_block_limits`, which both call sites of this
    /// probe guard separately. Look through to the target like for `MaterializedView` (failing closed
    /// when it cannot be resolved).
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || storageRebuildsDeduplicationIdsOnInsert(target, depth + 1);
    }

    /// `MaterializedView` and proxies pass the write through to the target table's sink within the
    /// same pipeline, preserving the deduplication info: look through them (failing closed when the
    /// target cannot be resolved).
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || storageRebuildsDeduplicationIdsOnInsert(target, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageRebuildsDeduplicationIdsOnInsert(proxy->getNested(), depth + 1);

    return false;
}


bool InsertDependenciesBuilder::forwardedInsertReachesDependentView(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// Follow the forwarding chain to the concrete local target where it is known ...
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        if (!target)
            return true;
        /// The nested `INSERT` into a storage that does not push the inserted rows to its dependent views
        /// (`Kafka`, `NATS`, `RabbitMQ`, also behind further `Alias` and proxy hops) runs none of them,
        /// see `createChainWithDependencies`.
        if (target->noPushingToViewsOnInserts())
            return false;
        return forwardedInsertReachesDependentView(target, context, depth + 1);
    }
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || forwardedInsertReachesDependentView(target, context, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return forwardedInsertReachesDependentView(proxy->getNested(), context, depth + 1);

    /// ... and fail closed where the ultimate target is not cheaply known here: `Distributed` and `Buffer`
    /// forward the write through a separate (remote or background) `INSERT` that may reach a dependent view,
    /// and a `TimeSeries` opens nested `INSERT`s into its inner tables, which may have dependent views of
    /// their own. A `Buffer` over a plain destination without dependent views reaches none, and neither
    /// does a `Distributed` table writing only into such a local table.
    if (bufferWriteIsInsensitiveToFanOut(storage) || distributedWriteIsInsensitiveToFanOut(storage, context))
        return false;
    if (dynamic_cast<const StorageDistributed *>(storage.get()) || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// A concrete local target: it is a hazard if it has any dependent materialized view. Whether that view
    /// (or a further view down the chain) actually deduplicates is not verified here - the outer parallel
    /// fan-out fails closed on the presence of a dependent view, keeping the write single-stream. A target
    /// with no dependent view can never lose rows to the fan-out, so `max_insert_threads` keeps applying.
    return hasExecutableDependentView(storage, context);
}


bool InsertDependenciesBuilder::forwardedInsertHidesDependentView(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// `Alias` executes a full nested `INSERT` into its target per sink (`AliasSink`), so the target's
    /// dependent-view graph is expanded only inside that nested `INSERT` at execution time -
    /// `collectAllDependencies` never sees it. Anything the nested write can reach counts as hidden.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || forwardedInsertReachesDependentView(target, context, depth + 1);
    }

    /// `Distributed` and `Buffer` forward the write through a separate (remote or background) `INSERT`
    /// whose destination is not cheaply known here, and a `TimeSeries` expands the dependent-view graph
    /// of its inner tables only inside the nested `INSERT`s `TimeSeriesSink` opens at execution time:
    /// fail closed. A `Buffer` over a plain destination without dependent views hides none, and neither does
    /// a `Distributed` table writing only into such a local table.
    if (bufferWriteIsInsensitiveToFanOut(storage) || distributedWriteIsInsensitiveToFanOut(storage, context))
        return false;
    if (dynamic_cast<const StorageDistributed *>(storage.get()) || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// `MaterializedView` and proxies pass the write through within this pipeline, and
    /// `collectAllDependencies` follows their targets: look through them (failing closed when the
    /// target cannot be resolved).
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || forwardedInsertHidesDependentView(target, context, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return forwardedInsertHidesDependentView(proxy->getNested(), context, depth + 1);

    /// A concrete local target: its dependent views are visible to `collectAllDependencies`, so the
    /// hazard scan over `storages` checks them (and whether their targets actually deduplicate)
    /// directly - nothing is hidden.
    return false;
}


bool InsertDependenciesBuilder::bufferWriteIsInsensitiveToFanOut(const StoragePtr & storage)
{
    const auto * buffer = dynamic_cast<const StorageBuffer *>(storage.get());
    if (!buffer)
        return false;

    /// A destination that is not configured or cannot be resolved right now may still appear before
    /// the buffer is flushed: fail closed.
    auto destination = buffer->getDestinationTable();
    if (!destination || !castStorage<MergeTreeData>(destination, DeferredTable::Load))
        return false;

    /// The flush runs in the buffer's own context, so only the properties of the destination table
    /// itself are considered: its deduplication window, and every dependent view registered for it,
    /// regardless of the settings that could make the nested `INSERT` skip some of them.
    return !storageDeduplicatesBlocksOnInsert(destination)
        && DatabaseCatalog::instance().getDependentViews(destination->getStorageID()).empty();
}


bool InsertDependenciesBuilder::distributedWriteIsInsensitiveToFanOut(const StoragePtr & storage, ContextPtr context)
{
    const auto * distributed = dynamic_cast<const StorageDistributed *>(storage.get());
    if (!distributed)
        return false;

    /// A remote server may forward the write further (e.g. into a `Buffer` that flushes in its own context),
    /// so every write must stay on this server.
    /// With `insert_shard_id` only that shard is written (see `DistributedSink::writeSync`), so only it matters.
    const auto cluster = distributed->getCluster();
    const auto & shards_info = cluster->getShardsInfo();
    if (shards_info.empty())
        return false;
    auto shard_writes_only_locally = [](const Cluster::ShardInfo & shard_info)
    {
        return shard_info.isLocal() && !shard_info.hasRemoteConnections();
    };
    if (const UInt64 shard_id = context->getSettingsRef()[Setting::insert_shard_id])
    {
        if (shard_id > shards_info.size() || !shard_writes_only_locally(shards_info[shard_id - 1]))
            return false;
    }
    else
    {
        for (const auto & shard_info : shards_info)
            if (!shard_writes_only_locally(shard_info))
                return false;
    }

    /// Null when `prefer_localhost_replica` is disabled: then the local shards are written through connections.
    auto target = tryGetDistributedLocalTarget(*distributed, context);
    if (!target || !castStorage<MergeTreeData>(target, DeferredTable::Load))
        return false;

    return !storageDeduplicatesBlocksOnInsert(target)
        && DatabaseCatalog::instance().getDependentViews(target->getStorageID()).empty();
}


bool InsertDependenciesBuilder::hasExecutableDependentView(const StoragePtr & storage, ContextPtr context)
{
    const auto & settings = context->getSettingsRef();

    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
    {
        try
        {
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            auto view_lock = view
                ? view->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
                : nullptr;
            if (!view_lock)
                continue;

            const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get());
            if (!materialized_view)
                return true;

            const auto metadata = view->getInMemoryMetadataPtr(context, false);
            if (metadata->getSelectQuery().select_table_id != storage->getStorageID())
                continue;

            /// Use the current INSERT context rather than the view's creation context. The latter can
            /// retain a stale target-table entry after `DROP TABLE`, while the dependency builder will
            /// correctly prune the same view from its executable graph.
            auto target = DatabaseCatalog::instance().tryGetTable(materialized_view->getTargetTableId(), context);
            auto target_lock = target
                ? target->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
                : nullptr;
            if (!target_lock)
            {
                if (settings[Setting::ignore_materialized_views_with_dropped_target_table]
                    || settings[Setting::materialized_views_ignore_errors])
                    continue;

                return true;
            }

            return true;
        }
        catch (...) // Ok: an error may be ignored by `materialized_views_ignore_errors`.
        {
            if (!settings[Setting::materialized_views_ignore_errors])
                return true;
        }
    }

    return false;
}
bool InsertDependenciesBuilder::storageForwardsInsertToSeparateContext(const StoragePtr & storage, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// `Buffer` flushes its accumulated data to the destination through a nested `INSERT` built from the
    /// buffer's *own* context (`StorageBuffer::writeBlockToDestination` copies `getContext()`, not this
    /// query's context), so this query's deduplication settings never reach that write. `Distributed`
    /// forwards the write to a remote shard whose table is not cheaply known here and may itself be (or
    /// forward to) such a `Buffer`: this query's settings do travel to the shard, but the shard's `Buffer`
    /// would then flush in its own context. In both cases disabling deduplication for this `INSERT` does
    /// not make the write fan-out safe, so fail closed. A `Buffer` over a destination that never
    /// deduplicates and has no dependent views is the exception: its own context has nothing to apply
    /// to the flush that the fan-out could break, see `bufferWriteIsInsensitiveToFanOut`.
    if (bufferWriteIsInsensitiveToFanOut(storage))
        return false;
    if (dynamic_cast<const StorageBuffer *>(storage.get()) || dynamic_cast<const StorageDistributed *>(storage.get()))
        return true;

    /// `Alias` / `MaterializedView` / proxies run their nested `INSERT` in this query's context (the
    /// `AliasSink` copies the context passed to `StorageAlias::write`), so this query's deduplication
    /// settings do reach their write - the separate-context switch only happens if the chain ends in a
    /// `Buffer` or a `Distributed`. Follow the chain, failing closed when a forwarded-to target cannot be
    /// resolved.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || storageForwardsInsertToSeparateContext(target, depth + 1);
    }
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || storageForwardsInsertToSeparateContext(target, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageForwardsInsertToSeparateContext(proxy->getNested(), depth + 1);

    /// Every other engine writes in this query's context, so this query's deduplication settings reach the
    /// write and no separate-context treatment is needed.
    return false;
}


bool InsertDependenciesBuilder::dependentViewForwardsInsertToSeparateContext(
    const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    const auto & settings = context->getSettingsRef();

    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
    {
        auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
        auto view_lock = view
            ? view->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
            : nullptr;
        /// A view that cannot be resolved or locked is being dropped concurrently:
        /// `collectAllDependencies` prunes such a view from the executable graph, so it runs nothing.
        if (!view_lock)
            continue;

        /// Fail closed on a dependent view that is not a materialized view (its write path is not
        /// modelled here).
        const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get());
        if (!materialized_view)
            return true;

        /// A stale catalog dependency whose view no longer reads from `storage` is pruned from the
        /// executable graph by `collectAllDependencies` (the `select_table_id` check), so it runs
        /// nothing - skip it here as well, like the other hidden-view probes do.
        const auto metadata = view->getInMemoryMetadataPtr(context, false);
        if (metadata->getSelectQuery().select_table_id != storage->getStorageID())
            continue;

        /// Resolve the target through the current INSERT context. The view's creation context can
        /// retain its dropped target, while the executable graph skips the view when requested.
        auto target = DatabaseCatalog::instance().tryGetTable(materialized_view->getTargetTableId(), context);
        auto target_lock = target
            ? target->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
            : nullptr;
        if (!target_lock)
        {
            if (settings[Setting::ignore_materialized_views_with_dropped_target_table]
                || settings[Setting::materialized_views_ignore_errors])
                continue;

            return true;
        }

        /// The view target itself (or a forwarding chain it starts) switches to a separate context ...
        if (storageForwardsInsertToSeparateContext(target, depth + 1))
            return true;
        /// ... or the target cascades into further dependent views that do ...
        if (dependentViewForwardsInsertToSeparateContext(target, context, depth + 1))
            return true;
        /// ... or the target is an `Alias` hiding yet another dependent-view graph that does.
        if (forwardedInsertHidesDependentViewForwardingToSeparateContext(target, context, depth + 1))
            return true;
    }
    return false;
}


bool InsertDependenciesBuilder::forwardedInsertHidesDependentViewForwardingToSeparateContext(
    const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// An `Alias` executes a full nested `INSERT` into its target per sink (`AliasSink`), so the
    /// target's dependent-view graph is expanded only inside that nested `INSERT` at execution time -
    /// the outer builder never sees it. Check that hidden graph for a separate-context forwarder, and
    /// follow further `Alias` hops of the target chain.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        if (!target)
            return true;
        /// The nested `INSERT` into a storage that does not push to its dependent views runs none of them.
        if (target->noPushingToViewsOnInserts())
            return false;
        return dependentViewForwardsInsertToSeparateContext(target, context, depth + 1)
            || forwardedInsertHidesDependentViewForwardingToSeparateContext(target, context, depth + 1);
    }

    /// `Distributed` and `Buffer` switch to a separate context themselves; the write into them is
    /// already kept single-stream by `storageForwardsInsertToSeparateContext`, so nothing hidden
    /// behind them needs to be reported here.
    if (dynamic_cast<const StorageDistributed *>(storage.get()) || dynamic_cast<const StorageBuffer *>(storage.get()))
        return false;

    /// A `TimeSeries`, in contrast, runs the nested `INSERT`s of its inner tables in a copy of *this*
    /// query's context (`TimeSeriesSink::createTargetPipeline`), so it is not caught by
    /// `storageForwardsInsertToSeparateContext` - yet the graph behind those inner tables is expanded
    /// only inside those nested `INSERT`s and may contain a `Buffer` that flushes in its own context.
    /// Fail closed: this query's deduplication settings cannot make such a fan-out safe.
    if (dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// `MaterializedView` and proxies pass the write through within this pipeline, and
    /// `collectAllDependencies` follows their targets: look through them (failing closed when the
    /// target cannot be resolved).
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || forwardedInsertHidesDependentViewForwardingToSeparateContext(target, context, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return forwardedInsertHidesDependentViewForwardingToSeparateContext(proxy->getNested(), context, depth + 1);

    /// A concrete local target: its dependent views are visible to `collectAllDependencies`, so the
    /// hazard scan over `storages` checks them (and the graphs their `Alias` targets hide) directly -
    /// nothing is hidden at this level.
    return false;
}

bool InsertDependenciesBuilder::isSequentialQuorumInsert(const Settings & settings)
{
    return !settings[Setting::insert_quorum_parallel]
        && (settings[Setting::insert_quorum].is_auto || settings[Setting::insert_quorum].valueOr(0) >= 2);
}


bool InsertDependenciesBuilder::storageMayWriteToReplicatedTable(const StoragePtr & storage, size_t depth) const
{
    return storageMayWriteToReplicatedTable(storage, init_context, depth);
}


bool InsertDependenciesBuilder::storageMayWriteToReplicatedTable(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    if (castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load))
        return true;

    /// A `MaterializedView` and proxies pass the write through to their target within this pipeline:
    /// follow the chain, failing closed when the target cannot be resolved. A view that is inserted into
    /// directly (e.g. behind an `Alias`) writes through a nested `INSERT` that expands the dependent views
    /// of its target as well, so inspect them too.
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || storageMayWriteToReplicatedTable(target, context, depth + 1)
            || dependentViewMayWriteToReplicatedTable(target, context, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageMayWriteToReplicatedTable(proxy->getNested(), context, depth + 1);

    /// Unlike the other forwarding storages, an `Alias` has a locally resolvable target. Its nested
    /// `INSERT` expands the target's dependent-view graph only at execution time, so inspect that
    /// hidden graph here. This keeps the fan-out for `Alias` -> plain `MergeTree` while still
    /// serializing a quorum write that reaches a replicated target through an alias or its views.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || storageMayWriteToReplicatedTable(target, context, depth + 1)
            || (!target->noPushingToViewsOnInserts() && dependentViewMayWriteToReplicatedTable(target, context, depth + 1));
    }

    /// A forwarding storage runs a nested `INSERT` whose destination graph is not visible here: an
    /// `Distributed` writes to remote shards whose tables are not cheaply known here, a `Buffer`
    /// flushes to a destination that can forward further, and a `TimeSeries` opens nested `INSERT`s
    /// into its inner target tables inside `TimeSeriesSink`. Any of them may end on a
    /// `ReplicatedMergeTree`, so fail closed.
    if (storageHidesWriteTarget(storage, depth))
        return true;

    /// A concrete local non-replicated target: its writes are not quorum writes.
    return false;
}


bool InsertDependenciesBuilder::dependentViewMayWriteToReplicatedTable(const StoragePtr & storage, size_t depth) const
{
    return dependentViewMayWriteToReplicatedTable(storage, init_context, depth);
}


bool InsertDependenciesBuilder::dependentViewMayWriteToReplicatedTable(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    const auto & settings = context->getSettingsRef();

    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
    {
        try
        {
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            auto view_lock = view
                ? view->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
                : nullptr;
            if (!view_lock)
                continue;

            const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get());
            if (!materialized_view)
                return true;

            const auto metadata = view->getInMemoryMetadataPtr(context, false);
            if (metadata->getSelectQuery().select_table_id != storage->getStorageID())
                continue;

            /// Resolve through the current INSERT context for consistency with `observePath`.
            /// `StorageMaterializedView::tryGetTargetTable` uses the view's context, which can retain
            /// a stale target-table entry after `DROP TABLE`.
            auto target = DatabaseCatalog::instance().tryGetTable(materialized_view->getTargetTableId(), context);
            auto target_lock = target
                ? target->tryLockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout])
                : nullptr;
            if (!target_lock)
            {
                if (settings[Setting::ignore_materialized_views_with_dropped_target_table]
                    || settings[Setting::materialized_views_ignore_errors])
                    continue;

                return true;
            }

            if (storageMayWriteToReplicatedTable(target, context, depth + 1)
                || dependentViewMayWriteToReplicatedTable(target, context, depth + 1))
                return true;
        }
        catch (...) // Ok: an error may be ignored by `materialized_views_ignore_errors`.
        {
            if (!settings[Setting::materialized_views_ignore_errors])
                return true;
        }
    }

    return false;
}


bool InsertDependenciesBuilder::mayCreateSequentialQuorumPart(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    if (isSequentialQuorumInsert(context->getSettingsRef()))
        return storageMayWriteToReplicatedTable(storage, context, depth);

    /// The write into `storage` itself is not a quorum write, but the writes it forwards to may run with
    /// other contexts.
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        /// `StorageMaterializedView::write` writes into the target table with the `SQL SECURITY` context of the view.
        auto target = materialized_view->tryGetTargetTable();
        if (!target)
            return false;
        ContextPtr view_context;
        try
        {
            const auto view_metadata = storage->getInMemoryMetadataPtr(context, false);
            view_context = view_metadata->getSQLSecurityOverriddenContext(context);
        }
        catch (...) // Ok: the error is left to the write into the view, which fails the same way.
        {
            /// The `SQL SECURITY` context of the view cannot be built (e.g. its definer cannot be resolved),
            /// so the settings of its write are unknown: assume it may be a quorum write. The INSERT must not
            /// fail here: a `Buffer` over the view may only keep the rows in memory and never write into it.
            return true;
        }
        /// The nested INSERT into the view expands the dependent views of the target table as well.
        return mayCreateSequentialQuorumPart(target, view_context, depth + 1)
            || dependentViewMayCreateSequentialQuorumPart(target, view_context, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return mayCreateSequentialQuorumPart(proxy->getNested(), context, depth + 1);

    auto forwarded_to = [&](const StoragePtr & target, const ContextPtr & target_context)
    {
        /// The nested `INSERT` into a storage that does not push to its dependent views runs none of them.
        return target
            && (mayCreateSequentialQuorumPart(target, target_context, depth + 1)
                || (!target->noPushingToViewsOnInserts()
                    && dependentViewMayCreateSequentialQuorumPart(target, target_context, depth + 1)));
    };

    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
        return forwarded_to(alias->tryGetTargetTable(), context);
    if (const auto * buffer = dynamic_cast<const StorageBuffer *>(storage.get()))
        return forwarded_to(buffer->getDestinationTable(), buffer->getDestinationWriteContext(context));
    if (const auto * distributed = dynamic_cast<const StorageDistributed *>(storage.get()))
        return forwarded_to(tryGetDistributedLocalTarget(*distributed, context), context);
    if (const auto * time_series = dynamic_cast<const StorageTimeSeries *>(storage.get()))
    {
        for (auto kind : StorageTimeSeries::getTargetKinds())
            if (time_series->hasTarget(kind) && forwarded_to(time_series->tryGetTargetTable(kind, context), context))
                return true;
        return false;
    }

    return false;
}


bool InsertDependenciesBuilder::dependentViewMayCreateSequentialQuorumPart(const StoragePtr & storage, ContextPtr context, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    const auto & settings = context->getSettingsRef();
    const auto storage_id = storage->getStorageID();

    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage_id))
    {
        try
        {
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get());
            if (!materialized_view)
                continue;

            const auto metadata = view->getInMemoryMetadataPtr(context, false);
            /// A stale dependency is skipped by the nested INSERT as well, see `InsertDependenciesBuilder::observePath`.
            if (metadata->getSelectQuery().select_table_id != storage_id)
                continue;

            /// The view writes into its target with its own `SQL SECURITY` context, see `createSelectInsertContext`.
            const auto view_context = metadata->getSQLSecurityOverriddenContext(context);
            auto target = DatabaseCatalog::instance().tryGetTable(materialized_view->getTargetTableId(), context);
            if (!target)
            {
                /// The nested INSERT fails without writing anything, unless the view is skipped.
                if (isSequentialQuorumInsert(view_context->getSettingsRef())
                    && !settings[Setting::ignore_materialized_views_with_dropped_target_table]
                    && !settings[Setting::materialized_views_ignore_errors])
                    return true;
                continue;
            }

            if (mayCreateSequentialQuorumPart(target, view_context, depth + 1)
                || dependentViewMayCreateSequentialQuorumPart(target, view_context, depth + 1))
                return true;
        }
        catch (...) // Ok: an error may be ignored by `materialized_views_ignore_errors`.
        {
            if (!settings[Setting::materialized_views_ignore_errors])
                return true;
        }
    }

    return false;
}


bool InsertDependenciesBuilder::storageHidesQuorumWriteTarget(const StoragePtr & storage, size_t depth) const
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// An `Alias` resolves to a local target. A direct target can therefore participate in the
    /// per-target convergence check; only a target's dependent views remain hidden from this graph.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || (!target->noPushingToViewsOnInserts() && dependentViewMayWriteToReplicatedTable(target, depth + 1))
            || storageHidesQuorumWriteTarget(target, depth + 1);
    }

    if (dynamic_cast<const StorageDistributed *>(storage.get())
        || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    /// A view that is inserted into directly (e.g. behind an `Alias`) writes through a nested `INSERT` that
    /// expands the dependent views of its target as well, so they are hidden from this graph, as for an `Alias`.
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || dependentViewMayWriteToReplicatedTable(target, depth + 1)
            || storageHidesQuorumWriteTarget(target, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageHidesQuorumWriteTarget(proxy->getNested(), depth + 1);

    return false;
}


String InsertDependenciesBuilder::getVisibleQuorumWriteTargetKey(const StoragePtr & storage) const
{
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
        return getVisibleQuorumWriteTargetKey(alias->tryGetTargetTable());

    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
        return getVisibleQuorumWriteTargetKey(materialized_view->tryGetTargetTable());

    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return getVisibleQuorumWriteTargetKey(proxy->getNested());

    /// `ReplicatedMergeTreeSink::checkQuorumPrecondition` uses `<zookeeper_path>/quorum/status`.
    if (auto replicated = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load))
        return fmt::format("keeper:{}:{}", replicated->getZooKeeperName(), replicated->getZooKeeperPath());

    return "table:" + storage->getStorageID().getFullNameNotQuoted();
}


bool InsertDependenciesBuilder::storageHidesWriteTarget(const StoragePtr & storage, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    if (dynamic_cast<const StorageAlias *>(storage.get())
        || dynamic_cast<const StorageDistributed *>(storage.get())
        || dynamic_cast<const StorageBuffer *>(storage.get())
        || dynamic_cast<const StorageTimeSeries *>(storage.get()))
        return true;

    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || storageHidesWriteTarget(target, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return storageHidesWriteTarget(proxy->getNested(), depth + 1);

    return false;
}


void InsertDependenciesBuilder::computeQuorumStreamRequirements()
{
    /// Every branch of the executable graph - the destination and each dependent view - owns one sink
    /// writing into its physical target table (`inner_tables` maps the branch to that target). Count
    /// the writers that may produce a quorum part, per target.
    ///
    /// Whether a write is a non-parallel quorum write is decided by the context of its branch, not by the
    /// settings of the INSERT query: a dependent view writes with the context of its `SQL SECURITY` definer,
    /// whose profile may enable the quorum while the query does not, or the other way round. A branch whose
    /// own write is not a quorum write may still create quorum parts through the writes hidden behind its
    /// target (e.g. the definer views behind an `Alias`), see `mayCreateSequentialQuorumPart`.
    ///
    /// Walk only the branches reachable from `root_view` via `dependent_views`: `collectAllDependencies`
    /// may leave an orphaned `inner_tables` entry for a view it later pruned from the graph - e.g. a view
    /// whose dropped target is ignored by `ignore_materialized_views_with_dropped_target_table`, or whose
    /// expansion failed under `materialized_views_ignore_errors`. Such a branch never creates a sink, so
    /// it must not be counted as a writer.
    std::unordered_map<String, size_t> replicated_writers_per_target;
    size_t replicated_writers = 0;
    bool any_hidden_writer = false;
    bool converging_replicated_writers = false;

    std::function<void(const StorageIDMaybeEmpty &)> visit = [&] (const StorageIDMaybeEmpty & branch_id)
    {
        if (!skip_destination_table || branch_id != root_view)
        {
            const auto & target_id = inner_tables.at(branch_id);

            auto it = storages.find(target_id);
            const StoragePtr target_storage = it == storages.end() ? nullptr : it->second;

            auto context_it = insert_contexts.find(branch_id);
            const ContextPtr branch_context = context_it == insert_contexts.end() ? init_context : context_it->second;

            if (target_storage
                    ? mayCreateSequentialQuorumPart(target_storage, branch_context)
                    : isSequentialQuorumInsert(branch_context->getSettingsRef()))
            {
                ++replicated_writers;
                if (!target_storage || storageHidesQuorumWriteTarget(target_storage))
                    any_hidden_writer = true;
                else
                {
                    auto & writers_to_target = replicated_writers_per_target[getVisibleQuorumWriteTargetKey(target_storage)];
                    ++writers_to_target;
                    if (writers_to_target >= 2)
                        converging_replicated_writers = true;
                }
            }
        }

        if (auto children = dependent_views.find(branch_id); children != dependent_views.end())
            for (const auto & child_id : children->second)
                visit(child_id);
    };
    visit(root_view);

    /// The `max_insert_threads` fan-out duplicates every branch's sink into one sink per stream, all
    /// writing the same table concurrently - so a single (possibly hidden) replicated writer already
    /// makes the fan-out unsafe.
    quorum_single_stream = replicated_writers > 0;

    /// The dependent-view branches of a single stream write to distinct targets: two of them conflict
    /// only when they produce quorum parts of the same table. Fail closed when a hidden writer makes
    /// such a convergence impossible to rule out - unless it is the only writer that may reach a
    /// replicated table at all (whatever its nested `INSERT` runs is serialized by that nested query
    /// itself, which observes the same settings and derives the same requirements).
    quorum_sequential_views = converging_replicated_writers || (any_hidden_writer && replicated_writers >= 2);
}

bool InsertDependenciesBuilder::forwardedInsertHidesSerialDestination(
    const StoragePtr & storage, ContextPtr context, bool preserve_input_order, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    /// Only the nested `INSERT` of an `AliasSink` expands its target's dependent-view graph, so the outer
    /// builder never sees a destination inside it.
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || insertReachesSerialDestination(target, context, preserve_input_order, depth + 1);
    }

    /// `MaterializedView` and proxies pass the write through within this pipeline: look through them.
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || forwardedInsertHidesSerialDestination(target, context, preserve_input_order, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return forwardedInsertHidesSerialDestination(proxy->getNested(), context, preserve_input_order, depth + 1);

    return false;
}

bool InsertDependenciesBuilder::insertReachesSerialDestination(
    const StoragePtr & storage, ContextPtr context, bool preserve_input_order, size_t depth)
{
    if (depth > max_insert_forwarding_depth)
        return true;

    if (!storage->supportsParallelInsert() || (preserve_input_order && storage->isInsertOrderSensitive()))
        return true;

    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
    {
        auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
        const auto * materialized_view = view ? dynamic_cast<const StorageMaterializedView *>(view.get()) : nullptr;
        if (!materialized_view)
            return true;

        /// Resolve the target through the context of the INSERT, as `observePath` does: the view's own
        /// context can retain a stale entry after `DROP TABLE`. A view whose target is dropped is pruned
        /// from the graph of the nested `INSERT` under these settings and creates no sink there, so it
        /// must not serialize the outer fan-out either, like in `dependentViewMayWriteToReplicatedTable`.
        auto target = DatabaseCatalog::instance().tryGetTable(materialized_view->getTargetTableId(), context);
        if (!target)
        {
            const auto & settings = context->getSettingsRef();
            if (settings[Setting::ignore_materialized_views_with_dropped_target_table]
                || settings[Setting::materialized_views_ignore_errors])
                continue;
            return true;
        }
        if (insertReachesSerialDestination(target, context, preserve_input_order, depth + 1))
            return true;
    }

    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
    {
        auto target = alias->tryGetTargetTable();
        return !target || insertReachesSerialDestination(target, context, preserve_input_order, depth + 1);
    }
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
    {
        auto target = materialized_view->tryGetTargetTable();
        return !target || insertReachesSerialDestination(target, context, preserve_input_order, depth + 1);
    }
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return insertReachesSerialDestination(proxy->getNested(), context, preserve_input_order, depth + 1);

    return false;
}


InsertDependenciesBuilder::InsertDependenciesBuilder(
    StoragePtr table, ASTPtr query, SharedHeader insert_header,
    bool async_insert_, bool skip_destination_table_, size_t max_insert_threads,
    ContextPtr context, InsertStartGatesPtr insert_start_gates_, bool preserve_input_order, QuerySnapshotStorePtr query_snapshot_store_)
    : init_table_id(getInsertTableID(table, query))
    , init_storage(table)
    , init_query(query)
    , init_header(std::move(insert_header))
    , init_context(context)
    , async_insert(async_insert_)
    , skip_destination_table(skip_destination_table_)
    , query_snapshot_store(std::move(query_snapshot_store_))
    /// The registry is inherited from the outer INSERT when this builder serves a nested INSERT
    /// running in the outer query's context (an `AliasSink`), so the gates of the destination
    /// tables are shared with the sinks of the outer query's other branches.
    , insert_start_gates(insert_start_gates_ ? std::move(insert_start_gates_) : std::make_shared<InsertStartGates>())
    , views_error_registry(std::make_shared<ViewErrorsRegistry>())
    , logger(getLogger("InsertDependenciesBuilder"))
{
    const auto & settings = init_context->getSettingsRef();

    const ASTInsertQuery * as_insert_query = init_query->as<ASTInsertQuery>();
    insert_null_as_default = as_insert_query && as_insert_query->select && settings[Setting::insert_null_as_default];

    deduplicate_blocks = isDeduplicationEnabledForInsert(async_insert, settings);
    LOG_DEBUG(logger, "deduplicate_blocks : {}", deduplicate_blocks);
    deduplicate_blocks_in_dependent_materialized_views = deduplicate_blocks && settings[Setting::deduplicate_blocks_in_dependent_materialized_views];
    materialized_views_ignore_errors = settings[Setting::materialized_views_ignore_errors];
    /// Squashing from multiple streams breaks deduplication for now so the optimization will be disabled
    /// if deduplication for MVs is enabled
    /// TODO: for sync insert we could squash at the first level
    squash_parallel_inserts = !deduplicate_blocks_in_dependent_materialized_views && settings[Setting::materialized_views_squash_parallel_inserts];
    ignore_materialized_views_with_dropped_target_table = settings[Setting::ignore_materialized_views_with_dropped_target_table];

    collectAllDependencies();

    computeQuorumStreamRequirements();

    /// An `Alias` reports only its target's `supportsParallelInsert`, but each of its sinks runs a separate
    /// nested `INSERT` that also writes the target's dependent views, so check the destinations hidden there.
    auto all_sinks_support_parallel_insert = std::ranges::all_of(storages, [&] (const auto & storage)
    {
        return isView(storage.first)
            || (storage.second->supportsParallelInsert()
                && (!preserve_input_order || !storage.second->isInsertOrderSensitive())
                && !forwardedInsertHidesSerialDestination(storage.second, init_context, preserve_input_order));
    });

    /// Fanning out the writing side to `max_insert_threads` sink chains also fans out the dependent
    /// materialized-view chains when `parallel_view_processing` is enabled. Each branch then gets its own
    /// per-stream `UpdateDeduplicationInfoWithViewIDTransform`, whose `view_block_number` restarts from zero.
    /// The view-level deduplication ids still fold in the SOURCE block number, so they stay distinct across
    /// branches as long as the source numbering is global: without strict insert block limits the source
    /// block number is stamped by the single-stream head of the pipeline before the fan-out, and the
    /// fan-out is safe. With `use_strict_insert_block_limits` the source block number is stamped per branch
    /// *after* the fan-out, so two identical source blocks landing on different branches produce identical
    /// view-level ids and one of them is skipped as a duplicate - silently dropping rows of a single
    /// parallel `INSERT`. Keep the dependent-MV deduplication path single-stream in that case.
    ///
    /// A dependent-MV target that forwards the write through a nested `INSERT` that stamps the
    /// deduplication info from scratch (`Distributed`, `Buffer`) restarts the numbering per branch on
    /// its own, so for such a target the fan-out is hazardous even without strict limits. An `Alias`
    /// target preserves an already-stamped chunk across its nested `INSERT` (the nested
    /// `AddDeduplicationInfoTransform` does not restamp a chunk that has already visited a view), so
    /// it is hazardous only under strict limits, like a concrete local target.
    ///
    /// The collision only drops rows when some dependent-MV target sink actually deduplicates. If every
    /// dependent target has its deduplication window disabled (e.g. a plain `MergeTree` target with
    /// `non_replicated_deduplication_window = 0`, or a non-deduplicating engine), the per-branch numbering
    /// is never consulted, so the fan-out stays safe and `max_insert_threads` should keep applying.
    ///
    /// The scan below sees every dependent target `collectAllDependencies` reaches, but a dependent-MV
    /// target that forwards the write through a nested `INSERT` (an `Alias`) hides its own dependent-view
    /// graph: that graph is expanded only inside the nested `INSERT` at execution time. A strict insert's
    /// per-branch source block number survives the hop - the chunk has already visited a view, so the
    /// nested `INSERT` preserves its deduplication info instead of restamping it - and a deduplicating
    /// view target behind the hop then sees colliding view-level ids for identical blocks on different
    /// branches. Whether that hidden view chain actually deduplicates cannot be checked from here, so
    /// strict inserts fail closed on the presence of a dependent view behind such a hop.
    const bool strict_insert_block_limits = !async_insert && settings[Setting::use_strict_insert_block_limits];
    const bool any_dependent_target_dedup_hazard = std::ranges::any_of(storages, [&] (const auto & entry)
    {
        if (isView(entry.first) || entry.first == init_table_id)
            return false;
        if ((strict_insert_block_limits || storageRebuildsDeduplicationIdsOnInsert(entry.second))
            && storageDeduplicatesBlocksOnInsert(entry.second))
            return true;
        return strict_insert_block_limits && forwardedInsertHidesDependentView(entry.second, init_context);
    });
    /// A dependent-MV target that forwards its write through a nested `INSERT` in a *separate* context
    /// (`Buffer` flushes in its own context; `Distributed` writes on a remote shard that may itself
    /// forward to such a `Buffer`) does not observe this query's `deduplicate_insert` /
    /// `insert_deduplicate` / `deduplicate_blocks_in_dependent_materialized_views` settings, so it can
    /// still deduplicate on its final destination even when deduplication is disabled here. Each parallel
    /// branch's `BufferSink` / `DistributedSink` then restarts the source block numbering from zero, so
    /// identical blocks on different branches collide on that destination and rows are silently dropped -
    /// the same hazard the top-level path guards against for a direct `Buffer` / `Distributed` target in
    /// `InterpreterInsertQuery` via `storageForwardsInsertToSeparateContext`. Fail closed on such a
    /// dependent target regardless of this query's deduplication settings. A dependent target that is
    /// an `Alias` additionally hides its own target's dependent-view graph behind the nested `INSERT`
    /// its `AliasSink` runs, so a separate-context forwarder inside that hidden graph must be probed
    /// explicitly - `collectAllDependencies` never expands it.
    const bool any_dependent_target_forwards_to_separate_context = std::ranges::any_of(storages, [&] (const auto & entry)
    {
        if (isView(entry.first) || entry.first == init_table_id)
            return false;
        return storageForwardsInsertToSeparateContext(entry.second)
            || forwardedInsertHidesDependentViewForwardingToSeparateContext(entry.second, init_context);
    });

    const bool mv_dedup_single_stream = isViewsInvolved()
        && ((deduplicate_blocks_in_dependent_materialized_views && any_dependent_target_dedup_hazard)
            || any_dependent_target_forwards_to_separate_context);

    /// A non-parallel quorum insert permits a single in-flight quorum part per table, so it must not
    /// produce quorum parts through several sinks running concurrently. Whether this insert can do so
    /// is derived from the collected sink graph (see `computeQuorumStreamRequirements`): the fan-out
    /// stays available when no branch of the write may reach a `ReplicatedMergeTree` table. This
    /// keeps both the plain `INSERT` and the `INSERT SELECT` fan-out single-stream when needed.
    if (all_sinks_support_parallel_insert
        && (settings[Setting::parallel_view_processing] || !isViewsInvolved())
        && !mv_dedup_single_stream
        && !quorum_single_stream)
        sink_stream_size = max_insert_threads;
}

namespace
{

/// Receives the output of all the streams of an `INSERT` and commits its write sessions when they have finished.
class InsertCommitSink final : public ISink
{
public:
    struct Session
    {
        StorageIDMaybeEmpty view_id;
        StorageWriteSessionPtr session;
        /// The session of the target of a view with `materialized_views_ignore_errors`:
        /// an error of its commit is an error of the view, like an error of its sinks.
        bool ignore_errors = false;
    };

    InsertCommitSink(SharedHeader header, std::vector<Session> sessions_, QuerySnapshotStorePtr query_snapshot_store_)
        : ISink(std::move(header))
        , sessions(std::move(sessions_))
        , query_snapshot_store(std::move(query_snapshot_store_))
    {
    }

    String getName() const override { return "InsertCommitSink"; }

protected:
    void consume(Chunk /*chunk*/) override {}

    void onFinish() override
    {
        if (isCancelled())
            return;

        QuerySnapshotPtr snapshot;
        if (query_snapshot_store)
        {
            snapshot = query_snapshot_store->getLastCommittedSnapshot();
            if (!snapshot)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot commit the insert: Query Snapshot is not completed");
        }

        for (const auto & [view_id, session, ignore_errors] : sessions)
        {
            if (!ignore_errors)
            {
                session->commit(snapshot);
                continue;
            }

            try
            {
                session->commit(snapshot);
            }
            catch (...)
            {
                tryLogException(
                    addStorageToException(std::current_exception(), view_id),
                    getLogger("InsertCommitSink"),
                    "Cannot push to the storage. Error is ignored because the setting materialized_views_ignore_errors is enabled.",
                    LogsLevel::warning);
            }
        }
    }

private:
    std::vector<Session> sessions;
    QuerySnapshotStorePtr query_snapshot_store;
};

/// Stands in for the sink of a view that failed to be created, so that `FinalizingViewsTransform` handles the error.
class RethrowingSink final : public SinkToStorage
{
public:
    RethrowingSink(SharedHeader header, std::exception_ptr exception_)
        : SinkToStorage(std::move(header))
        , exception(std::move(exception_))
    {
    }

    String getName() const override { return "RethrowingSink"; }

protected:
    void onStart() override { std::rethrow_exception(exception); }
    void consume(Chunk & /*chunk*/) override {}

private:
    std::exception_ptr exception;
};

}

bool InsertDependenciesBuilder::destinationSharesNestedOffsets() const
{
    return sharesNestedOffsets(storages.at(inner_tables.at(root_view)));
}

StorageWriteSessionPtr InsertDependenciesBuilder::getWriteSession(const StorageIDMaybeEmpty & view_id) const
{
    if (auto it = write_sessions.find(view_id); it != write_sessions.end())
        return it->second;

    const auto & inner_table_id = inner_tables.at(view_id);
    auto session = storages.at(inner_table_id)->beginWrite(
        select_queries.at(view_id), metadata_snapshots.at(inner_table_id), insert_contexts.at(view_id), async_insert);

    write_sessions.emplace(view_id, session);
    return session;
}

ProcessorPtr InsertDependenciesBuilder::createCommitSink(SharedHeader header) const
{
    /// The reversed post-order of the views: a view goes after all the views it depends on, even if it is reached by several paths.
    std::vector<StorageIDMaybeEmpty> views_order;
    StorageIDSet visited;
    std::function<void(const StorageIDMaybeEmpty &)> visit = [&](const StorageIDMaybeEmpty & view_id)
    {
        if (!visited.insert(view_id).second)
            return;
        for (const auto & child_view_id : dependent_views.at(view_id) | std::views::reverse)
            visit(child_view_id);
        views_order.push_back(view_id);
    };
    visit(root_view);

    std::vector<InsertCommitSink::Session> sessions;
    sessions.reserve(write_sessions.size());
    for (const auto & view_id : views_order | std::views::reverse)
        if (auto it = write_sessions.find(view_id); it != write_sessions.end())
            sessions.emplace_back(view_id, it->second, materialized_views_ignore_errors && view_id != root_view);

    chassert(sessions.size() == write_sessions.size());
    return std::make_shared<InsertCommitSink>(std::move(header), std::move(sessions), query_snapshot_store);
}

namespace
{

struct SquashingTransformContext
{
    size_t num_squashing_transforms = 0;
    bool squashing_transform_added = false;
    OutputPorts::iterator output_it;
    InputPorts::iterator input_it;
};

}

VectorWithMemoryTracking<Chain> InsertDependenciesBuilder::createChainWithDependenciesForAllStreams(ProcessorPtr * returning_output) const
{
    InputPorts::iterator returning_input_it;
    if (returning_output)
    {
        if (skip_destination_table)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "RETURNING is not supported for inserts without a destination table");

        *returning_output = std::make_shared<ResizeProcessor>(output_headers.at(root_view), sink_stream_size, 1);
        returning_input_it = (*returning_output)->getInputs().begin();
    }

    VectorWithMemoryTracking<Chain> insert_chains;
    std::vector<SquashingProcessorsMap> squashing_processor_maps;
    std::unordered_map<
        StorageIDMaybeEmpty,
        SquashingTransformContext,
        StorageID::DatabaseAndTableNameHash,
        StorageID::DatabaseAndTableNameEqual>
        views_to_squashing_context;

    insert_chains.reserve(sink_stream_size);

    if (squash_parallel_inserts)
        squashing_processor_maps.reserve(sink_stream_size);

    bool has_squashing_transforms = false;
    for (size_t i = 0; i < sink_stream_size; ++i)
    {
        InputPort * returning_input = nullptr;
        if (returning_output)
        {
            returning_input = &*returning_input_it;
            ++returning_input_it;
        }
        insert_chains.emplace_back(createChainWithDependencies(returning_input));
        if (squash_parallel_inserts)
        {
            /// Collect total amount of squashing transforms for each destination table so we can create
            /// shrink/expand processors with enough input/output ports.
            /// Collect all squashing processors for each chain so we don't need to recreate same chain for each destination table.
            for (const auto & [view_id, apply_squashing_processors] : squashing_processors)
            {
                has_squashing_transforms |= !apply_squashing_processors.empty();
                views_to_squashing_context[view_id].num_squashing_transforms += apply_squashing_processors.size();
            }
            squashing_processor_maps.emplace_back(std::move(squashing_processors));
        }
    }

    if (!squash_parallel_inserts || !has_squashing_transforms)
        return insert_chains;

    /// We need to extract processors from chain and modify it.
    /// For each destination table we do the following:
    ///   - In first chain with it, we will add new chain of processors consisting of
    ///     shrink processor -> PlanSquashingTransform -> expand processor
    ///     We also connect the output and input ports of shrink and expand processors.
    ///   - For every other chain with the same destination table we won't add new processors,
    ///     we will connect processors created in first chain using the input and output port
    ///     of shrink and expand processors.
    /// We can create the chains only after processing all other chains because all ports need to be connected.
    std::vector<std::pair<Processors, QueryPlanResourceHolder>> result_data;
    result_data.reserve(insert_chains.size());

    for (auto && [chain, squashing_processors_for_chain] : std::views::zip(insert_chains, squashing_processor_maps))
    {
        auto resources = chain.detachResources();
        auto processor_list = std::move(chain.getProcessors());

        for (const auto & [view_id, apply_squashing_processors] : squashing_processors_for_chain)
        {
            auto & squashing_context = views_to_squashing_context.at(view_id);
            Processors squashing_processors_list;
            /// First time we saw this destination table.
            /// Add required processors, connect it and store it's output and input port iterator so other
            /// chains with the same destination table can use it.
            if (!squashing_context.squashing_transform_added)
            {
                const auto & output_header = output_headers.at(view_id);
                const auto & inner_storage = storages.at(view_id);
                auto insert_context = insert_contexts.at(view_id);
                bool table_prefers_large_blocks = inner_storage->prefersLargeBlocks();
                const auto & settings = insert_context->getSettingsRef();

                if (squashing_context.num_squashing_transforms > 1)
                {
                    squashing_processors_list.emplace_back(
                        std::make_shared<ResizeProcessor>(output_header, squashing_context.num_squashing_transforms, 1));
                }

                bool squash_with_strict_limits = settings[Setting::use_strict_insert_block_limits] && !async_insert;
                auto & plan_squashing_transform = squashing_processors_list.emplace_back(
                    std::make_shared<PlanSquashingTransform>(
                        output_header,
                        table_prefers_large_blocks ? settings[Setting::min_insert_block_size_rows] : settings[Setting::max_block_size],
                        table_prefers_large_blocks ? capInsertBlockSizeBytesToMemoryLimit(settings[Setting::min_insert_block_size_bytes], settings) : 0ULL,
                        settings[Setting::max_insert_block_size],
                        settings[Setting::max_insert_block_size_bytes],
                        squash_with_strict_limits));

                if (squashing_context.num_squashing_transforms > 1)
                {
                    auto & shrink_processor = squashing_processors_list.front();
                    auto & expand_processor = squashing_processors_list.emplace_back(
                        std::make_shared<ResizeProcessor>(output_header, 1, squashing_context.num_squashing_transforms));

                    connect(shrink_processor->getOutputs().front(), plan_squashing_transform->getInputs().front());
                    connect(plan_squashing_transform->getOutputs().front(), expand_processor->getInputs().front());
                }

                squashing_context.output_it = squashing_processors_list.back()->getOutputs().begin();
                squashing_context.input_it = squashing_processors_list.front()->getInputs().begin();
            }

            for (const auto & apply_squashing_processor_it : apply_squashing_processors)
            {
                auto before_squashing_processor_it = std::prev(apply_squashing_processor_it);
                connect((*before_squashing_processor_it)->getOutputs().front(), *squashing_context.input_it, true);
                ++squashing_context.input_it;

                connect(*squashing_context.output_it, (*apply_squashing_processor_it)->getInputs().front(), true);
                ++squashing_context.output_it;

                if (!std::exchange(squashing_context.squashing_transform_added, true))
                {
                    chassert(!squashing_processors_list.empty());
                    processor_list.splice(apply_squashing_processor_it, std::move(squashing_processors_list));
                    squashing_processors_list.clear();
                }
            }
        }

        result_data.push_back(std::make_pair(std::move(processor_list), std::move(resources)));
    }

    VectorWithMemoryTracking<Chain> result_chains;
    result_chains.reserve(result_data.size());

    for (auto & [processor_list, resources] : result_data)
    {
        auto & chain = result_chains.emplace_back(std::move(processor_list));
        chain.attachResources(std::move(resources));
        chain.setNumThreads(getViewProcessingNumThreads());
        chain.setConcurrencyControl(init_context->getSettingsRef()[Setting::use_concurrency_control]);
    }

    return result_chains;
}


Chain InsertDependenciesBuilder::createChainWithDependencies(InputPort * returning_input) const
{
    Chain result;

    if (!skip_destination_table)
    {
        result = Chain::concat(std::move(result), createPreSink(root_view));
        Chain sink = createSink(root_view);

        if (returning_input)
        {
            /// Copy the data, which is going to be written into the table, to `returning_input`.
            /// The fork is in the middle of the chain, because a chain has to end with a single output.
            auto fork = std::make_shared<ForkProcessor>(result.getOutputHeader(), 2);
            connect(result.getOutputPort(), fork->getInputs().front());
            connect(fork->getOutputs().front(), sink.getInputPort());
            connect(fork->getOutputs().back(), *returning_input);

            size_t num_threads = result.getNumThreads() + sink.getNumThreads();
            QueryPlanResourceHolder resources = result.detachResources();
            resources.append(sink.detachResources());

            Processors processors = std::move(result.getProcessors());
            processors.push_back(std::move(fork));
            processors.splice(processors.end(), std::move(sink.getProcessors()));

            result = Chain(std::move(processors));
            result.attachResources(std::move(resources));
            result.setNumThreads(num_threads);
        }
        else
            result = Chain::concat(std::move(result), std::move(sink));
    }

    // *Log storages have method `noPushingToViewsOnInserts` returned `true`.
    // When data is inserted to the *Log storages, then it is not supposed to be inserted to the dependent views
    // When *Log storages push data to the dependent views, then `skip_destination_table` is true, data is pushed to the views only, not to the destination table
    if (!init_storage->noPushingToViewsOnInserts() || skip_destination_table)
    {
        result = Chain::concat(std::move(result), createPostSink(root_view));
    }

    if (skip_destination_table && result.empty())
    {
        /// This can happen when a Kafka/FileLog/etc. engine table has no materialized views attached.
        /// Instead of throwing, just discard the data, matching the old behavior.
        LOG_WARNING(logger, "Table '{}' doesn't have any dependencies, data will be discarded", init_table_id);
        result.addSink(std::make_shared<NullSinkToStorage>(output_headers.at(root_view)));
    }

    result.setNumThreads(getViewProcessingNumThreads());
    result.setConcurrencyControl(init_context->getSettingsRef()[Setting::use_concurrency_control]);

    result.addInsertDependenciesBuilder(shared_from_this());

    return result;
}


std::pair<ContextPtr, ContextPtr> InsertDependenciesBuilder::createSelectInsertContext(const DependencyPath & path)
{
    const auto & current = path.current();

    const auto & metadata = metadata_snapshots.at(current);
    auto parent_select_context = select_contexts.at(path.parent(2));
    auto select_context = metadata->getSQLSecurityOverriddenContext(parent_select_context);
    /// The view query is stored SQL: read table names in it as written.
    select_context->setAllowCompoundTableIdentifierQualification(false);
    if (select_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        select_context->setSetting("enable_case_insensitive_syntax", false);
    if (metadata->sql_security_type != SQLSecurityType::DEFINER && metadata->sql_security_type != SQLSecurityType::NONE)
    {
        select_context->setQueryAccessInfo(parent_select_context->getQueryAccessInfoPtr());
        /// An `INSERT` has no result to filter.
        if (!select_context->getSettingsRef()[Setting::additional_result_filter].value.empty())
            select_context->setSetting("additional_result_filter", Field{""});
        /// Nor does the caller's constraint on it apply to the `SETTINGS` of the view's own query.
        auto caller_constraints = select_context->getSettingsConstraintsAndCurrentProfiles();
        if (caller_constraints->constraints.has("additional_result_filter"))
        {
            auto view_constraints = std::make_shared<SettingsConstraintsAndProfileIDs>(*caller_constraints);
            view_constraints->constraints.erase("additional_result_filter");
            select_context->setSettingsConstraintsAndCurrentProfiles(std::move(view_constraints));
        }
    }
    // Processing of blocks for MVs is done block by block, and there will
    // be no parallel reading after (plus it is not a costless operation)
    select_context->setSetting("parallelize_output_from_storages", Field{false});

    auto insert_context = Context::createCopy(select_context);
    insert_context->setQueryAccessInfo(parent_select_context->getQueryAccessInfoPtr());
    if (dynamic_cast<StorageMaterializedView *>(storages.at(current).get()))
        insert_context->setInsertSource(InsertSource::MaterializedView);
    else
        insert_context->setInsertSource(std::nullopt);
    if (!deduplicate_blocks_in_dependent_materialized_views)
        insert_context->setSetting("insert_deduplicate", Field{false});

    const auto & insert_settings = insert_context->getSettingsRef();
    // Separate min_insert_block_size_rows/min_insert_block_size_bytes for children
    if (insert_settings[Setting::min_insert_block_size_rows_for_materialized_views])
        insert_context->setSetting("min_insert_block_size_rows", insert_settings[Setting::min_insert_block_size_rows_for_materialized_views].value);
    if (insert_settings[Setting::min_insert_block_size_bytes_for_materialized_views])
        insert_context->setSetting("min_insert_block_size_bytes", insert_settings[Setting::min_insert_block_size_bytes_for_materialized_views].value);

    return {select_context, insert_context};
}


String InsertDependenciesBuilder::debugTree() const
{
    WriteBufferFromOwnString output_buffer;

    DependencyPath path;
    std::function<void(StorageIDMaybeEmpty)> visit = [&](const StorageIDMaybeEmpty & id)
    {
        path.pushBack(id);
        SCOPE_EXIT({
            path.popBack();
        });

        output_buffer << debugPath(path);

        if (isView(id))
        {
            if (inner_tables.contains(id))
                visit(inner_tables.at(id));
        }
        else
        {
            auto view_id = path.parent(1);
            chassert(isView(view_id));
            for (const auto & child_id: dependent_views.at(view_id))
                visit(child_id);
        }
    };

    visit(root_view);
    return output_buffer.str();
}


String InsertDependenciesBuilder::debugPath(const DependencyPath & path) const
{
    static const String tab = "    ";
    WriteBufferFromOwnString output_buffer;
    output_buffer << "{\n";
    output_buffer << tab << "path " << path.debugInfo() << "\n";

    const auto & current = path.current();

    if (isView(current))
    {
        output_buffer << tab << "it is a view\n";
        output_buffer << tab << "source table: " << (source_tables.contains(current) ? source_tables.at(current).getTableName() : "<not set>") << "\n";
        output_buffer << tab << "select query: " << select_queries.at(current)->formatForLogging() << "\n";

        if (metadata_snapshots.contains(current))
        {
            auto view_metadata = metadata_snapshots.at(current);
            output_buffer << tab << "view table header: " << view_metadata->getSampleBlock().dumpStructure() << "\n";
        }

        auto inner_id = inner_tables.at(current);
        output_buffer << tab << "inner table: " << inner_id.getTableName() << "\n";
        auto inner_metadata = metadata_snapshots.at(inner_id);
        output_buffer << tab << "inner table header: " << inner_metadata->getSampleBlock().dumpStructure() << "\n";


        output_buffer << tab << "input header: " << input_headers.at(current)->dumpStructure() << "\n";
        output_buffer << tab << "output header: " << output_headers.at(current)->dumpStructure() << "\n";
    }
    else
    {
        output_buffer << tab << "it is a table\n";
        output_buffer << tab << "related view: " << fmt::format("{}", path.parent(1)) << "\n";
    }

    output_buffer << "}\n";
    return output_buffer.str();
}


bool InsertDependenciesBuilder::observePath(const DependencyPath & path)
{
    const auto & parent = path.parent(1);
    const auto & current = path.current();

    /// The target of a view is resolved by the same identity as the `INSERT` check on it below: the definer
    /// of a `SQL SECURITY DEFINER` view, and nobody (no check) for `NONE` and for a view without `SQL SECURITY`.
    ContextPtr resolve_context = init_context;
    if (current != init_table_id && isView(parent))
        resolve_context = metadata_snapshots.at(parent)->sql_security_type ? insert_contexts.at(parent) : init_context->getGlobalContext();

    auto storage = current == init_table_id ? init_storage : resolveStorageProxyLoading(DatabaseCatalog::instance().tryGetTable(current, resolve_context));
    auto lock = storage ? storage->tryLockForShare(init_context->getInitialQueryId(), init_context->getSettingsRef()[Setting::lock_acquire_timeout]) : nullptr;
    if (!lock)
    {
        if (current == init_table_id)
            throw Exception(
                ErrorCodes::UNKNOWN_TABLE,
                "Table '{}' doesn't exists.",
                init_table_id);

        if (isView(parent))
        {
            if (parent == init_table_id)
                throw Exception(
                    ErrorCodes::UNKNOWN_TABLE,
                    "Target table '{}' of view '{}' doesn't exists.",
                    current, init_table_id);

            if (!ignore_materialized_views_with_dropped_target_table)
                throw Exception(
                    ErrorCodes::UNKNOWN_TABLE,
                    "Target table '{}' of view '{}' doesn't exists.",
                    current, init_table_id);

            LOG_INFO(logger, "Trying to access target table '{}' of view '{}' but it doesn't exist", current, parent);
            return false;
        }

        LOG_INFO(logger, "Trying to access view '{}' but it doesn't exist", current);
        return false;
    }

    chassert(storage);

    /// `InterpreterInsertQuery` refreshes only the root target; do the same here, once per storage, in the parent view's context.
    /// Views are skipped: only a non-view `current` has a view parent, and a regular root table is keyed as `root_view` (`{}`).
    if (current != init_table_id && !storage->isView() && !metadata_snapshots.contains(current))
        storage->updateExternalDynamicMetadataIfExists(insert_contexts.at(parent));

    auto * materialized_view = dynamic_cast<StorageMaterializedView *>(storage.get());
    /// The override of a materialized view also looks up its target, with no access check, only to copy its virtual columns.
    auto metadata = materialized_view ? storage->IStorage::getInMemoryMetadataPtr(init_context, false) : storage->getInMemoryMetadataPtr(init_context, false);

    if (materialized_view && current != init_table_id)
    {
        /// A view selects from its own source, never from the view that forwards into it, so on a target edge
        /// the check below is never satisfied and the path is abandoned with no output header. Abandoning is
        /// right for a view reached as a dependent, which is skipped, but `createPreSink` requires the header
        /// of the view the insert addresses.
        if (parent == init_table_id && isView(parent) && inner_tables.at(parent) == current)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Table '{}' is a materialized view, so it cannot be the target of materialized view '{}'. "
                "Use the target table of '{}' instead.",
                current, parent, current);

        StorageIDMaybeEmpty select_table_id = metadata->getSelectQuery().select_table_id;
        if (select_table_id != parent)
        {
            /// It may happen if materialized view query was changed and it doesn't depend on this source table anymore.
            /// See setting `allow_experimental_alter_materialized_view_structure`.
            /// A stale dependency can also point through a table name that now belongs to another valid dependency.
            /// Validate the relation before updating the shared maps, so rejecting this path cannot remove the valid one.
            LOG_INFO(logger, "Table '{}' is not a source for view '{}' anymore, current source is '{}'",
                parent, current, select_table_id);
            return false;
        }
    }

    /// A node is observed once per path, so keep the first observation: everything derived below, in
    /// particular `output_headers`, is paired with this storage and snapshot when the sink is built.
    auto [snapshot_it, snapshot_inserted] = metadata_snapshots.try_emplace(current, metadata);
    if (snapshot_inserted)
    {
        storages[current] = storage;
        storage_locks[current] = std::move(lock);
    }
    else
    {
        metadata = snapshot_it->second;
        /// Re-derive from the pinned handle, so the branch below describes the object it came from.
        materialized_view = dynamic_cast<StorageMaterializedView *>(storages.at(current).get());
    }

    /// A streaming engine applies its `SQL SECURITY` only to parsing the data it consumes, see `StreamingSQLSecurity`:
    /// the insert into its views runs with the context of the engine.
    const bool root_applies_sql_security = !(current == init_table_id && StreamingSQLSecurity::parsesBackgroundDataAsDefiner(*storages.at(current)));

    auto set_defaults_for_root_view = [&] (const StorageIDMaybeEmpty & root_view_, const StorageIDMaybeEmpty & inner_table_)
    {
        const auto select_context = root_applies_sql_security ? metadata->getSQLSecurityOverriddenContext(init_context) : Context::createCopy(init_context);
        const auto insert_context = Context::createCopy(select_context);

        if (root_applies_sql_security
            && (metadata->sql_security_type == SQLSecurityType::DEFINER || metadata->sql_security_type == SQLSecurityType::NONE)
            && init_context->hasQueryContext())
        {
            auto insert_query = make_intrusive<ASTInsertQuery>();
            insert_query->table_id = inner_table_;
            init_context->getQueryContext()->addSQLSecurityOverriddenBody(root_view_, select_context, insert_query);
            init_context->getQueryContext()->addSQLSecurityOverriddenBody(root_view_, insert_context, insert_query);
        }

        root_view = root_view_;
        inner_tables[root_view] = inner_table_;
        select_queries[root_view] = init_query;
        select_contexts[root_view] = select_context;
        insert_contexts[root_view] = insert_context;
        input_headers[root_view] = init_header;
        /// For background tasks (i.e. Buffer flush) there may not be any group
        if (auto thread_group = CurrentThread::getGroup())
            thread_groups[root_view] = thread_group;
        else
            thread_groups[root_view] = ThreadGroup::createForMaterializedView(init_context);
        views_error_registry->init(root_view);
        dependent_views[root_view] = {};
    };

    if (materialized_view)
    {
        if (current == init_table_id)
        {
            set_defaults_for_root_view(init_table_id, materialized_view->getTargetTableId());
            view_types[init_table_id] = QueryViewsLogElement::ViewType::MATERIALIZED;
            return true;
        }

        inner_tables[current] = materialized_view->getTargetTableId();
        source_tables[current] = parent;
        thread_groups[current] = ThreadGroup::createForMaterializedView(init_context);
        view_types[current] = QueryViewsLogElement::ViewType::MATERIALIZED;
        views_error_registry->init(current);

        select_queries[current] = metadata->getSelectQuery().inner_query;
        input_headers[current] = output_headers.at(path.parent(2));
        // output_headers is filled at next call observePath(inner_table)

        std::tie(select_contexts[current], insert_contexts[current]) = createSelectInsertContext(path);

        dependent_views[current] = {};

        if (const auto & source_writer_context = insert_contexts.at(path.parent(2)); source_writer_context->hasQueryContext())
            source_writer_context->getQueryContext()->addViewAccessInfo(current.getFullTableName());

        return true;
    }
    else
    {
        /// the last case is a regular table
        /// at the first iteration it is the init_table_id most likely
        /// the following iterations will be for inner tables of materialized views

        /// Each table is recorded in the context of its writer: the INSERT for the inserted table, the view for its
        /// target. For a `SQL SECURITY DEFINER` or `NONE` view that context becomes a separate query log row, so the
        /// user's row does not list the tables such a view writes. The target of a dependent view gets its columns
        /// later from `ExecutingInnerQueryFromViewTransform`: analyzing the SELECT here would take storage snapshots
        /// and execute scalar subqueries in table function arguments.
        const auto & writer_context = current == init_table_id ? init_context : insert_contexts.at(parent);
        if (writer_context->hasQueryContext())
        {
            Names column_names;
            if (current == init_table_id)
                column_names = init_header->getNames();
            else if (parent == init_table_id)
                column_names = columnsStoredBy(metadata->getColumns(), init_header->getNames());
            writer_context->getQueryContext()->addQueryAccessInfo(current, column_names);
        }

        if (current == init_table_id)
        {
            /// set root_view to `{}`/`StorageID::createEmpty()` and dependent_views[{}] to the init_table_id
            set_defaults_for_root_view({}, init_table_id);
            output_headers[{}] = std::make_shared<const Block>(metadata->getSampleBlock());
            view_types[{}] = QueryViewsLogElement::ViewType::DEFAULT;
            return true;
        }

        const auto & view_id = parent;

        chassert(inner_tables.at(view_id) == current);
        output_headers[view_id] = std::make_shared<const Block>(metadata->getSampleBlock());

        // TODO: remove sql_security_type check after we turn `ignore_empty_sql_security_in_create_view_query=false`
        auto view_storage = storages.at(view_id);
        auto * m_view = dynamic_cast<StorageMaterializedView *>(view_storage.get());
        chassert(m_view);
        bool check_access = !m_view->hasInnerTable() && metadata_snapshots.at(view_id)->sql_security_type;
        if (check_access)
            insert_contexts.at(view_id)->checkAccess(AccessType::INSERT, current, metadata->getSampleBlockInsertable().getNames());

        dependent_views[path.parent(3)].push_back(view_id);

        return true;
    }
}


void InsertDependenciesBuilder::collectAllDependencies()
{
    DependencyPath path;

    std::function<void(StorageIDMaybeEmpty)> expand = [&] (const StorageIDMaybeEmpty & id)
    {
        path.pushBack(id);
        SCOPE_EXIT({
             path.popBack();
        });

        try
        {
            if (!observePath(path))
                return;
        }
        catch (...)
        {
            if (!materialized_views_ignore_errors)
                throw;

            if (id == init_table_id)
                throw;

            auto view_id = isView(id) ? id : path.parent(1);

            if (view_id == init_table_id)
                throw;

            auto exception = addStorageToException(std::current_exception(), view_id);
            tryLogException(
                exception,
                logger,
                "Cannot push to the storage. Error is ignored because the setting materialized_views_ignore_errors is enabled.",
                LogsLevel::warning);
            logQueryView(view_id, exception, /*before_start*/ true);
            return;
        }

        if (isView(id))
        {
            auto inner_table = inner_tables.at(id);
            if (!inner_table.empty() && inner_table != id)
                expand(inner_table);
        }
        else
        {
            // Destination tables for StorageMaterializedView does not have id in inner_tables
            for (auto & child : DatabaseCatalog::instance().getDependentViews(id))
                expand(child);
        }
    };

    expand(init_table_id);

    chassert(path.empty());

    if (skip_destination_table)
    {
        output_headers[root_view] = init_header;
        for (const auto & child_id : dependent_views.at(root_view))
        {
            input_headers[child_id] = init_header;
        }
    }
}


Chain InsertDependenciesBuilder::createSelect(const StorageIDMaybeEmpty & view_id) const
{
    chassert(view_id != init_table_id);

    Chain result;

    auto select_query = select_queries.at(view_id);
    auto select_context = select_contexts.at(view_id);
    auto insert_context = insert_contexts.at(view_id);
    auto inner_table_id = inner_tables.at(view_id);
    auto inner_storage = storages.at(inner_table_id);
    auto output_header = output_headers.at(view_id);

    if (squash_parallel_inserts)
    {
        result.addSource(std::make_shared<ApplySquashingTransform>(output_header));
        squashing_processors[view_id].push_back(result.getProcessors().begin());
    }


    auto counting = std::make_shared<CountingTransform>(
        output_header,
        insert_context->getInsertSource(),
        insert_context->getQuota(),
        insert_context->getNormalizedQueryHash());
    counting->setProcessListElement(insert_context->getProcessListElement());
    counting->setProgressCallback(insert_context->getProgressCallback());
    counting->setRuntimeData(thread_groups.at(view_id));
    result.addSource(std::move(counting));

    auto source_table_id = source_tables.at(view_id);
    auto input_header = input_headers.at(view_id);
    /// The query log row for the writes of the view: the user's row, or the child row of a `SQL SECURITY DEFINER` or
    /// `NONE` view, whose insert context is a query context of its own.
    ContextMutablePtr query_context = insert_context->hasQueryContext() ? insert_context->getQueryContext() : nullptr;

    if (select_context->getSettingsRef()[Setting::use_async_executor_for_materialized_views])
    {
        auto executing_inner_query = std::make_shared<ExecutingInnerQueryFromViewTransform<PullingAsyncPipelineExecutor>>(
            input_header, output_header,
            select_query,
            source_table_id, storages.at(source_table_id), metadata_snapshots.at(source_table_id),
            view_id, storages.at(view_id), metadata_snapshots.at(view_id),
            inner_table_id, inner_storage, metadata_snapshots.at(inner_table_id),
            select_context,
            query_context,
            source_table_id == init_table_id ? skipped_virtual_columns : nullptr,
            async_insert,
            deduplicate_blocks_in_dependent_materialized_views);

        executing_inner_query->setRuntimeData(thread_groups.at(view_id));

        result.addSource(std::move(executing_inner_query));
    }
    else
    {
        auto executing_inner_query = std::make_shared<ExecutingInnerQueryFromViewTransform<PullingPipelineExecutor>>(
            input_header, output_header,
            select_query,
            source_table_id, storages.at(source_table_id), metadata_snapshots.at(source_table_id),
            view_id, storages.at(view_id), metadata_snapshots.at(view_id),
            inner_table_id, inner_storage, metadata_snapshots.at(inner_table_id),
            select_context,
            query_context,
            source_table_id == init_table_id ? skipped_virtual_columns : nullptr,
            async_insert,
            deduplicate_blocks_in_dependent_materialized_views);

        executing_inner_query->setRuntimeData(thread_groups.at(view_id));

        result.addSource(std::move(executing_inner_query));
    }

    return result;
}


Chain InsertDependenciesBuilder::createPreSink(const StorageIDMaybeEmpty & view_id) const
{
    chassert(!skip_destination_table);
    chassert(view_id == root_view);

    Chain result;

    auto inner_table_id = inner_tables.at(view_id);
    auto inner_metadata = metadata_snapshots.at(inner_table_id);
    auto output_header = output_headers.at(view_id);
    auto insert_context = insert_contexts.at(view_id);

    /// Widen Enum columns to their target type before adding defaults, so the valid Enum-widening
    /// conversion is applied here rather than tripping the structure-equality check when this chain
    /// connects to the sink built from the target header. addMissingDefaults only fills columns that
    /// are absent from the input, never retypes present ones.
    auto to_convert = mapWidenedEnumColumnsToTargetTypes(*input_headers.at(view_id), *output_header);

    /// The input of an insert into a materialized view has the types of the view query. EPHEMERAL columns are not in
    /// the output header, but the defaults read them, so convert them to their declared types, as a direct insert does.
    /// A `Nullable` input stays `Nullable`: `insert_null_as_default` lets the defaults see the NULL.
    /// A type that `equals` the input type, e.g. with another time zone, gets no cast from `makeConvertingActions`, so one is added.
    /// A NULL added by `Nullable` must come only from the source, so a value that fails to convert is still an error.
    const auto & inner_columns = inner_metadata->getColumns();
    std::vector<bool> nulls_from_source_only(to_convert.size(), false);
    NameSet ephemeral_columns;
    for (size_t i = 0; i < to_convert.size(); ++i)
    {
        auto & column = to_convert[i];
        const auto * description = inner_columns.tryGet(column.name);
        if (!description || description->default_desc.kind != ColumnDefaultKind::Ephemeral)
            continue;

        auto type = description->type;
        if (isNullableOrLowCardinalityNullable(column.type) && !isNullableOrLowCardinalityNullable(type))
        {
            /// `SimpleAggregateFunction` cannot be inside `Nullable`, so the NULL-carrying type uses its storage type.
            type = makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(type, column.type));
            nulls_from_source_only[i] = true;
        }
        column = ColumnWithTypeAndName(type, column.name);
        ephemeral_columns.insert(column.name);
    }

    auto converting_types_dag = ActionsDAG::makeConvertingActions(
        input_headers.at(view_id)->getColumnsWithTypeAndName(),
        to_convert,
        ActionsDAG::MatchColumnsMode::Name,
        insert_context,
        /*ignore_constant_values=*/ false,
        /*add_cast_columns=*/ false,
        /*new_names=*/ nullptr,
        /*columns_contain_compiled_function=*/ nullptr,
        /*materialize_constants=*/ true,
        &nulls_from_source_only);

    for (const auto & column : to_convert)
    {
        if (!ephemeral_columns.contains(column.name))
            continue;

        const auto & node = converting_types_dag.findInOutputs(column.name);
        if (node.result_type->getName() != column.type->getName())
            converting_types_dag.addOrReplaceInOutputs(converting_types_dag.addCast(node, column.type, column.name, insert_context));
    }

    auto adding_missing_defaults_dag = addMissingDefaults(
        Block(to_convert),
        output_header->getNamesAndTypesList(),
        inner_metadata->getColumns(),
        insert_context,
        insert_null_as_default,
        sharesNestedOffsets(storages.at(inner_table_id)),
        /*nested_sizes_from_defaults=*/ true);

    auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(
        Block(to_convert),
        adding_missing_defaults_dag.getRequiredColumnsNames(),
        insert_context,
        &inner_metadata->getColumns());

    auto merged_dag = ActionsDAG::merge(
        std::move(converting_types_dag),
        ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(adding_missing_defaults_dag)));

    /// Actually we don't know structure of input blocks from query/table,
    /// because some clients break insertion protocol (columns != header)
    result.addSink(std::make_shared<ConvertingTransform>(input_headers.at(view_id), std::make_shared<ExpressionActions>(std::move(merged_dag))));

    inner_metadata->check(result.getOutputHeader().getColumnsWithTypeAndName());

    /// Shrink over-allocated columns produced by materialization (e.g. a String materialized into a
    /// JSON column over-allocates its buffers) to fit, right after they are built and before the sink,
    /// to reduce peak memory usage on INSERT.
    const auto & insert_settings = insert_context->getSettingsRef();
    const double shrink_min_waste_ratio = static_cast<double>(insert_settings[Setting::shrink_over_allocated_columns_min_waste_ratio]);
    if (shrink_min_waste_ratio > 1.0)
        result.addSink(std::make_shared<ShrinkColumnsTransform>(
            result.getOutputSharedHeader(),
            shrink_min_waste_ratio,
            insert_settings[Setting::shrink_over_allocated_columns_min_waste_bytes]));

    return result;
}


Chain InsertDependenciesBuilder::createSink(const StorageIDMaybeEmpty & view_id) const
{
    /// view_id is empty for a direct INSERT into the table, non-empty when the table is a materialized
    /// view target. In the latter case the plain storage error names only the target, so add the view.
    if (view_id.empty())
        return createSinkImpl(view_id);

    std::exception_ptr exception;
    try
    {
        return createSinkImpl(view_id);
    }
    catch (Exception & e)
    {
        e.addMessage("while writing to target table {} of materialized view {}",
            inner_tables.at(view_id).getNameForLogs(), view_id.getNameForLogs());
        exception = std::current_exception();
    }
    catch (...)
    {
        exception = std::current_exception();
    }

    if (!materialized_views_ignore_errors || view_id == root_view)
        std::rethrow_exception(exception);

    return Chain(std::make_shared<RethrowingSink>(output_headers.at(view_id), exception));
}


Chain InsertDependenciesBuilder::createSinkImpl(const StorageIDMaybeEmpty & view_id) const
{
    const auto & inner_table_id = inner_tables.at(view_id);
    const auto & inner_storage = storages.at(inner_table_id);
    const auto & inner_metadata = metadata_snapshots.at(inner_table_id);
    const auto & insert_context = insert_contexts.at(view_id);
    const auto & header = output_headers.at(view_id);

    IInterpreter::checkStorageSupportsTransactionsIfNeeded(inner_storage, insert_context);

    Chain result;

    /// Add transform to remove Replicated columns. Right now no storage supports writing it.
    result.addSink(std::make_shared<RemovingReplicatedColumnsTransform>(header));

    /// Add transform to check if the sizes of arrays - elements of nested data structures doesn't match.
    /// We have to make this assertion before writing to table, because storage engine may assume that they have equal sizes.
    /// NOTE It'd better to do this check in serialization of nested structures (in place when this assumption is required),
    /// but currently we don't have methods for serialization of nested structures "as a whole".
    if (sharesNestedOffsets(inner_storage))
        result.addSink(std::make_shared<NestedElementsValidationTransform>(header));

    if (!inner_storage->supportsSparseSerialization())
        result.addSink(std::make_shared<RemovingSparseTransform>(header));

    auto constraints = inner_metadata->getConstraints();
    if (!constraints.empty())
        result.addSink(std::make_shared<CheckConstraintsTransform>(inner_table_id, header, constraints, insert_context));

    const bool has_dependent_materialized_views = !dependent_views.at(view_id).empty();

    if (dynamic_cast<StorageMaterializedView *>(inner_storage.get()))
    {
        // Data is never inserted to the StorageMaterializedView, it is inserted to its inner table
        UNREACHABLE();
    }
    else
    {
        const bool locks_table = inner_storage->locksTableUntilSinkFinishes();
        if (locks_table && tables_with_locking_sink.contains(inner_table_id))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Table {} with engine {} allows one writer at a time, so one INSERT cannot write into it from two places, "
                "for example from two materialized views",
                inner_table_id.getNameForLogs(),
                inner_storage->getName());

        auto sink = getWriteSession(view_id)->createSink();

        /// Only now: a view that failed to get a sink must not keep another view from writing into the table.
        if (locks_table)
            tables_with_locking_sink.insert(inner_table_id);

        sink->setRuntimeData(thread_groups.at(view_id));
        sink->setHasDependentMaterializedViews(has_dependent_materialized_views);
        sink->setCheckPreconditionsOnStart(view_id != root_view);
        /// The gate is keyed by the physical destination table: different materialized views
        /// converging on the same target table share one gate. The id of the storage itself carries
        /// its UUID, which tells a recreated table from the dropped one with the same name.
        ///
        /// The error of a materialized view branch is ignored under `materialized_views_ignore_errors`, so the
        /// rejection of its check must not reject a sibling branch writing into the same table with other limits.
        const bool isolate_check = !view_id.empty() && materialized_views_ignore_errors;
        sink->setInsertStartGate(
            insert_start_gates->get(inner_storage->getStorageID(), inner_storage),
            isolate_check,
            isolate_check ? std::weak_ptr<const void>(storages.at(view_id)) : std::weak_ptr<const void>());
        sink->setInsertStartGateFlushOf(insert_start_gates->getFlushedBy());
        /// A forwarding sink (`AliasSink`) threads the registry into the nested INSERT it runs, so
        /// the sinks created there share this query's gates. A no-op for the other sinks.
        sink->setInsertStartGateRegistry(insert_start_gates);
        sink->setHiddenPreWriteChecks(collectHiddenPreWriteChecks(
            inner_storage, insert_context, insert_start_gates, isolate_check ? storages.at(view_id) : StoragePtr{}));
        result.addSink(std::move(sink));
    }

    return result;
}


Chain InsertDependenciesBuilder::createPostSink(const StorageIDMaybeEmpty & view_id) const
{
    const auto & dependent_views_ids = dependent_views.at(view_id);
    if (dependent_views_ids.empty())
        return {};

    VectorWithMemoryTracking<Chain> view_chains;
    view_chains.reserve(dependent_views_ids.size());

    Blocks output_view_chains_headers;
    output_view_chains_headers.reserve(dependent_views_ids.size());

    for (const auto & child_view_id : dependent_views_ids)
    {
        ProfileEvents::increment(ProfileEvents::InsertQueriesWithSubqueries);
        ProfileEvents::increment(ProfileEvents::QueriesWithSubqueries);

        auto chain = Chain(std::make_shared<BeginingViewsTransform>(input_headers.at(child_view_id)));

        chain = Chain::concat(std::move(chain), createSelect(child_view_id));
        chain = Chain::concat(std::move(chain), createSink(child_view_id));

        /// Only a view that is pushed to has a child row.
        const auto sql_security = metadata_snapshots.at(child_view_id)->sql_security_type;
        const auto & parent_select_context = select_contexts.at(view_id);
        if ((sql_security == SQLSecurityType::DEFINER || sql_security == SQLSecurityType::NONE) && parent_select_context->hasQueryContext())
            parent_select_context->getQueryContext()->addSQLSecurityOverriddenBody(
                child_view_id, select_contexts.at(child_view_id), select_queries.at(child_view_id));

        chain = Chain::concat(std::move(chain), createPostSink(child_view_id));

        output_view_chains_headers.push_back(chain.getOutputHeader());
        view_chains.push_back(std::move(chain));
    }

    auto copying_data = std::make_shared<CopyTransform>(output_headers.at(view_id), dependent_views_ids.size());
    auto finalizing_views = std::make_shared<FinalizingViewsTransform>(std::move(output_view_chains_headers), dependent_views_ids, shared_from_this(), views_error_registry);
    auto out = copying_data->getOutputs().begin();
    auto in = finalizing_views->getInputs().begin();

    Processors processors;
    QueryPlanResourceHolder resources;
    for (auto & chain : view_chains)
    {
        resources.append(chain.detachResources());
        connect(*out, chain.getInputPort());
        connect(chain.getOutputPort(), *in);
        ++in;
        ++out;
        processors.splice(processors.end(), std::move(chain.getProcessors()));
    }
    view_chains.clear();

    processors.emplace_front(std::move(copying_data));
    processors.emplace_back(std::move(finalizing_views));

    auto result = Chain(std::move(processors));
    result.attachResources(std::move(resources));

    return result;
}


static String getCleanQueryAst(const ASTPtr & q, ContextPtr context)
{
    if (!q)
        return {};

    const auto max_length = context->getSettingsRef()[Setting::log_queries_cut_to_length];

    if (q->hasSecretParts())
    {
        return q->formatForLogging(max_length);
    }

    return wipeSensitiveDataAndCutToLength(q->formatWithSecretsOneLine(), max_length, true);
}


/// A half-built view can reach the log with its query stored but not its context. The context
/// only supplies the log cut-off, so the init one stands in for a missing one.
String InsertDependenciesBuilder::getViewQueryForLog(const StorageID & view_id) const
{
    auto query_it = select_queries.find(view_id);
    if (query_it == select_queries.end())
        return {};

    auto context_it = select_contexts.find(view_id);
    return getCleanQueryAst(query_it->second, context_it == select_contexts.end() ? init_context : context_it->second);
}


void InsertDependenciesBuilder::logQueryView(StorageID view_id, std::exception_ptr exception, bool before_start) const
{
    const auto & settings = init_context->getSettingsRef();
    if (!view_id || !settings[Setting::log_queries] || !settings[Setting::log_query_views])
        return;

    auto event_status = getQueryViewStatus(exception, before_start);
    if (event_status < settings[Setting::log_queries_min_type])
        return;

    if (!thread_groups.contains(view_id) || !view_types.contains(view_id) || !inner_tables.contains(view_id))
        return;

    const auto & thread_group = thread_groups.at(view_id);
    if (!thread_group)
        return;

    auto views_log = init_context->getQueryViewsLog();
    if (!views_log)
        return;

    const auto & view_type = view_types.at(view_id);
    const auto & inner_table_id = inner_tables.at(view_id);

    UInt64 elapsed_ms = thread_group->getGroupElapsedMs();

    UInt64 min_query_duration = settings[Setting::log_queries_min_query_duration_ms].totalMilliseconds();
    if (min_query_duration && elapsed_ms <= min_query_duration)
        return;

    try
    {
        views_log->add([&](QueryViewsLogElement & element)
        {
            auto event_time = std::chrono::system_clock::now();
            element.event_time = timeInSeconds(event_time);
            element.event_time_microseconds = timeInMicroseconds(event_time);

            element.view_duration_ms = elapsed_ms;
            element.initial_query_id = CurrentThread::getQueryId();

            element.view_name = view_id.getFullTableName();
            /// Not `view_id.uuid`: the id of a dependent view comes from the view dependency graph,
            /// which knows the tables by name only.
            element.view_uuid = storages.at(view_id)->getStorageID().uuid;
            element.view_type = view_type;
            element.view_query = getViewQueryForLog(view_id);
            element.view_target = inner_table_id.getFullTableName();

            element.peak_memory_usage = thread_group->memory_tracker.getPeak() > 0 ? thread_group->memory_tracker.getPeak() : 0;

            auto profile_counters = thread_group->performance_counters.getPartiallyAtomicSnapshot();

            element.read_rows = profile_counters[ProfileEvents::SelectedRows];
            element.read_bytes = profile_counters[ProfileEvents::SelectedBytes];
            element.written_rows = profile_counters[ProfileEvents::InsertedRows];
            element.written_bytes = profile_counters[ProfileEvents::InsertedBytes];

            if (settings[Setting::log_profile_events] != 0)
                element.profile_counters.emplace(profile_counters);

            if (settings[Setting::log_query_settings])
            {
                if (auto it = insert_contexts.find(view_id); it != insert_contexts.end())
                    element.view_settings = it->second->getSettingsRef().changedToPackedString();
            }

            element.status = event_status;
            element.exception_code = 0;
            if (exception)
            {
                element.exception_code = getExceptionErrorCode(exception);
                element.exception = getExceptionMessage(exception, false);
                if (settings[Setting::calculate_text_stack_trace])
                    element.stack_trace = getExceptionStackTraceString(exception);
            }
        });
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


void InsertDependenciesBuilder::DependencyPath::pushBack(StorageIDMaybeEmpty id)
{
    if (visited.contains(id))
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION, "Dependencies of the table {} are cyclic. Dependencies {} are pointing to {}.", path.front(), debugInfo(), id);

    path.push_back(id);
    visited.insert(id);
}


void InsertDependenciesBuilder::DependencyPath::popBack()
{
    visited.erase(path.back());
    path.pop_back();
}


String InsertDependenciesBuilder::DependencyPath::debugInfo() const
{
    return fmt::format("{}", fmt::join(path, " -> "));
}


QueryViewsLogElement::ViewStatus InsertDependenciesBuilder::getQueryViewStatus(const std::exception_ptr & exception, bool before_start)
{
    if (before_start)
        return QueryViewsLogElement::ViewStatus::EXCEPTION_BEFORE_START;

    if (exception)
        return QueryViewsLogElement::ViewStatus::EXCEPTION_WHILE_PROCESSING;

    return QueryViewsLogElement::ViewStatus::QUERY_FINISH;
}


bool InsertDependenciesBuilder::isViewsInvolved() const
{
    return isView(init_table_id) || !dependent_views.at(root_view).empty();
}


bool InsertDependenciesBuilder::trySkipVirtualColumn(const String & virtual_column) const
{
    const auto & source_metadata = metadata_snapshots.at(init_table_id);
    if (!source_metadata->virtuals.has(virtual_column))
        return false;

    /// The text of a stored query names every column that it reads, except for the columns in the body of a SQL function passed by name.
    auto may_read = [&](const ASTPtr & ast, const ContextPtr & context)
    {
        return ast->formatWithSecretsOneLine().contains(virtual_column) || mayReadAnyColumn({ast}, context, /* in_subqueries= */ true);
    };

    /// A view may read the column through an `ALIAS` column.
    for (const auto & column : source_metadata->getColumns())
        if (column.default_desc.expression && may_read(column.default_desc.expression, init_context))
            return false;

    for (const auto & view_id : dependent_views.at(root_view))
    {
        const auto & select_query = select_queries.at(view_id);
        const auto & select_context = select_contexts.at(view_id);
        const auto & settings = select_context->getSettingsRef();
        if (settings[Setting::asterisk_include_virtual_columns] || !settings[Setting::additional_table_filters].value.empty()
            || changesSettingsThatAddReads(*select_query) || may_read(select_query, select_context)
            || isReadRestrictedByRowPolicies(*storages.at(init_table_id), init_table_id, select_context))
            return false;
    }

    skipped_virtual_columns->insert(virtual_column);
    return true;
}


size_t InsertDependenciesBuilder::getViewProcessingNumThreads() const
{
    const auto & settings = init_context->getSettingsRef();
    /// The single sink stream of a non-parallel quorum insert is still duplicated into one branch per
    /// dependent view, and with `parallel_view_processing` enabled those branches run concurrently -
    /// so two views converging on one `ReplicatedMergeTree` target would still race two in-flight
    /// quorum parts of one query against each other. Push the views of such an insert sequentially:
    /// each branch's sink blocks in `commitPart` until the quorum of its part is satisfied, so the
    /// next branch starts with the quorum node already gone. Branches that write to distinct
    /// replicated tables do not conflict and keep running concurrently (see
    /// `computeQuorumStreamRequirements`).
    if (quorum_sequential_views && isViewsInvolved())
        return 1;
    if (settings[Setting::parallel_view_processing] || !isViewsInvolved())
        return static_cast<size_t>(settings[Setting::max_threads]);
    return 1;
}


StorageIDMaybeEmpty InsertDependenciesBuilder::DependencyPath::parent(size_t inheritance) const
{
    if (path.size() > inheritance)
    {
        auto it = path.rbegin();
        std::advance(it, inheritance);
        return *it;
    }
    return StorageIDMaybeEmpty{};
}


bool InsertDependenciesBuilder::isView(const StorageIDMaybeEmpty & id) const
{
    return inner_tables.contains(id);
}


Chain InsertDependenciesBuilder::createRetry(const std::vector<StorageIDMaybeEmpty> & path, StorageIDMaybeEmpty start_from, const std::string & partition) const
{
    chassert(!path.empty());

    LOG_DEBUG(logger, "Creating retry chain for path {}, partition <{}> starting from {}", fmt::join(path, "/"), partition, start_from);

    /// Behind a table with the `Alias` engine the deduplication info travels into a nested insert
    /// chain, and its visited views belong to the outer chain's builder, so this builder cannot
    /// rebuild them. A foreign element can appear anywhere in the path: at its end (a direct
    /// insert into the source table), at its start (a direct insert into a materialized view
    /// keeps the view as `start_from`), or in the middle (a regular-table root keeps an empty
    /// `start_from`, which every builder "owns" because `inner_tables` always contains the
    /// empty root, while the intermediate views of the outer chain are still foreign — and
    /// skipping them would silently drop their transformations from the retried rows). Require
    /// every element to be owned by this builder and refuse loudly otherwise, instead of
    /// failing with a bare `std::out_of_range` or losing rows below.
    auto foreign = std::find_if(path.begin(), path.end(), [this](const auto & id) { return !isView(id); });
    if (foreign != path.end() || !isView(start_from))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot rebuild the deduplication retry chain for '{}': it does not belong to this insert chain. "
            "This happens when deduplicated rows have to be recalculated after a table with the `Alias` engine. "
            "Retry path: {}",
            foreign != path.end() ? *foreign : start_from,
            fmt::join(path, "/"));

    Chain result;

    auto it = std::find(path.begin(), path.end(), start_from);
    chassert(it != path.end());

    if (!skip_destination_table && it == path.begin())
    {
        const auto & view_id = path.front();
        chassert(isView(view_id));

        result = Chain::concat(std::move(result), createPreSink(view_id));

        ++it;
    }
    else if (it == path.begin())
        ++it;

    for (; it != path.end(); ++it)
    {
        const auto & view_id = *it;
        chassert(isView(view_id));

        result = Chain::concat(std::move(result), createSelect(view_id));
    }

    const auto & view_id = path.back();

    /// Add transform to remove Replicated columns. Right now no storage supports writing it.
    result.addSink(std::make_shared<RemovingReplicatedColumnsTransform>(output_headers.at(view_id)));

    result.addSink(
        std::make_shared<SelectPartitionTransform>(
        partition,
        metadata_snapshots.at(inner_tables.at(view_id)),
        insert_contexts.at(view_id),
        output_headers.at(view_id)));

    return result;
}


Chain InsertDependenciesBuilder::createChainForDeduplicationRetry(const DeduplicationInfo & info, const std::string & partition_id) const
{
    return createRetry(info.visited_views, info.original_block_view_id, partition_id);
}

}

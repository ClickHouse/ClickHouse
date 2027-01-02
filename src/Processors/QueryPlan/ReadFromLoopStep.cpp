#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromLoopStep.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Storages/IStorage.h>
#include <Interpreters/DatabaseCatalog.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int TOO_MANY_RETRIES_TO_FETCH_PARTS;
}

class PullingPipelineExecutor;

namespace
{
    /// Build a query plan by constructing a synthetic SELECT query and running it through
    /// the interpreter. The FROM clause is either a catalog table (database.table) or a
    /// table function AST — exactly one of the two must be provided.
    void buildSelectQueryPlan(
        QueryPlan & plan,
        const Names & column_names,
        const SelectQueryInfo & query_info,
        ContextPtr context,
        const String & database = {},
        const String & table = {},
        const ASTPtr & table_function_ast = nullptr)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();

        auto select_expr_list = make_intrusive<ASTExpressionList>();
        for (const auto & col_name : column_names)
            select_expr_list->children.push_back(make_intrusive<ASTIdentifier>(col_name));
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expr_list));

        if (table_function_ast)
            select_query->addTableFunction(table_function_ast);
        else
            select_query->replaceDatabaseAndTable(database, table);

        auto select_ast = make_intrusive<ASTSelectWithUnionQuery>();
        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(select_query);
        select_ast->list_of_selects = list_of_selects;
        select_ast->children.push_back(std::move(list_of_selects));

        auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false);

        /// The analyzer substitutes the inserted block of a materialized view for its source table only when given it.
        InterpreterSelectQueryAnalyzer interpreter(
            select_ast, context, options, context->isViewInnerQuery() ? nullptr : context->getViewSource(), column_names);
        if (query_info.storage_limits)
            interpreter.addStorageLimits(*query_info.storage_limits);
        plan = std::move(interpreter).extractQueryPlan();
    }
}

class LoopSource : public ISource
{
public:

    LoopSource(
            const Names & column_names_,
            const SelectQueryInfo & query_info_,
            const StorageSnapshotPtr & storage_snapshot_,
            ContextPtr & context_,
            QueryProcessingStage::Enum processed_stage_,
            StoragePtr inner_storage_,
            ASTPtr inner_table_function_ast_,
            size_t max_block_size_,
            size_t num_streams_,
            String repeated_build_scope_name_)
            : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(column_names_)))
            , column_names(column_names_)
            , query_info(query_info_)
            , storage_snapshot(storage_snapshot_)
            , processed_stage(processed_stage_)
            , context(context_)
            , inner_storage(std::move(inner_storage_))
            , inner_table_function_ast(std::move(inner_table_function_ast_))
            , max_block_size(max_block_size_)
            , num_streams(num_streams_)
            , repeated_build_scope_name(std::move(repeated_build_scope_name_))
    {
    }

    String getName() const override { return "Loop"; }

    /// The source reads its table again whenever it ends, so only a consumer that stops reading ends it.
    bool isUnboundedSource() const override { return true; }

    void initLoop()
    {
        if (loop)
            return;

        QueryPlan plan;

        if (DatabaseCatalog::instance().isTableExist(inner_storage->getStorageID(), context))
        {
            auto modified_context = Context::createCopy(context);
            /// The table is read by its bound identity: its generated name is read as written.
            modified_context->setAllowCompoundTableIdentifierQualification(false);
            if (modified_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
                modified_context->setSetting("enable_case_insensitive_syntax", false);
            inner_context = modified_context;
            const auto & storage_id = inner_storage->getStorageID();
            buildSelectQueryPlan(
                plan, column_names, query_info, inner_context,
                storage_id.database_name, storage_id.table_name);
        }
        else if (inner_table_function_ast)
        {
            inner_context = Context::createCopy(context);
            buildSelectQueryPlan(
                plan, column_names, query_info, inner_context,
                {}, {}, inner_table_function_ast);
        }
        else
        {
            const auto metadata_snapshot = inner_storage->getInMemoryMetadataPtr(context, false);
            auto inner_storage_snapshot = inner_storage->getStorageSnapshot(metadata_snapshot, context);
            inner_storage->read(
                    plan,
                    column_names,
                    inner_storage_snapshot,
                    query_info,
                    context,
                    processed_stage,
                    max_block_size,
                    num_streams);
        }

        if (plan.isInitialized())
        {
            /// The table is planned again on every pass, while the header of this source was fixed when the query was
            /// planned. The structure can differ by now: a table function infers it from its data on every pass, and
            /// a table can be altered between the passes. Convert the columns to the types of the header, as a view does
            /// for its query, so that a chunk never has a column of another type than the header says.
            auto convert_actions_dag = ActionsDAG::makeConvertingActions(
                plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                getPort().getHeader().getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Position,
                context);
            auto converting = std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(convert_actions_dag));
            converting->setStepDescription("Convert the looped table to the structure of the source");
            plan.addStep(std::move(converting));

            /// Mark the region, so that the joins of the looped relation are counted once instead of
            /// once per pass. The name was taken while the pipeline holding this `loop` was assembled, so
            /// it is the same on every rebuild of that pipeline, see `makeScopeForPipelineBuiltLater`.
            QueryExecutionCounters::RepeatedPipelineBuildScope repeated_build_scope(repeated_build_scope_name);

            auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context));
            QueryPlanResourceHolder resources;
            auto pipe = QueryPipelineBuilder::getPipe(std::move(*builder), resources);
            query_pipeline = QueryPipeline(std::move(pipe));
            query_pipeline.addResources(std::move(resources));
            query_pipeline.disableProfileEventUpdate();
            executor = std::make_unique<PullingPipelineExecutor>(query_pipeline);
        }
        loop = true;
    }

    Chunk generate() override
    {
        while (true)
        {
            if (!loop)
                initLoop();

            Chunk chunk;

            if (query_info.trivial_limit > 0 && rows_read >= query_info.trivial_limit)
                return chunk;

            if (executor && executor->pull(chunk))
            {
                rows_read += chunk.getNumRows();
                retries_count = 0;
                if (query_info.trivial_limit == 0 || rows_read <= query_info.trivial_limit)
                    return chunk;

                size_t remaining_rows = query_info.trivial_limit + chunk.getNumRows() - rows_read;
                auto columns = chunk.detachColumns();
                for (auto & col : columns)
                    col = col->cut(0, remaining_rows);

                return {std::move(columns), remaining_rows};
            }

            ++retries_count;
            if (retries_count > max_retries_count)
                throw Exception(ErrorCodes::TOO_MANY_RETRIES_TO_FETCH_PARTS, "Too many retries to pull from storage");

            loop = false;
            executor.reset();
            query_pipeline.reset();
        }
    }

private:
    const Names column_names;
    SelectQueryInfo query_info;
    const StorageSnapshotPtr storage_snapshot;
    QueryProcessingStage::Enum processed_stage;
    ContextPtr context;
    StoragePtr inner_storage;
    ASTPtr inner_table_function_ast;
    size_t max_block_size;
    size_t num_streams;
    /// Names this `loop` for the deduplication of the joins it rebuilds, see `initLoop`.
    String repeated_build_scope_name;
    ContextPtr inner_context;
    // add retries. If inner_storage failed to pull X times in a row we'd better to fail here not to hang
    size_t retries_count = 0;
    size_t max_retries_count = 3;
    size_t rows_read = 0;
    bool loop = false;
    QueryPipeline query_pipeline;
    std::unique_ptr<PullingPipelineExecutor> executor;
};

static ContextPtr makeLoopContext(ContextPtr context)
{
    auto modified_context = Context::createCopy(context);
    modified_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
    /// The caller's result filter applies to the result of the outer query, not to each pass over the table.
    modified_context->setSetting("additional_result_filter", Field(""));
    return modified_context;
}

ReadFromLoopStep::ReadFromLoopStep(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        QueryProcessingStage::Enum processed_stage_,
        StoragePtr inner_storage_,
        ASTPtr inner_table_function_ast_,
        size_t max_block_size_,
        size_t num_streams_)
        : SourceStepWithFilter(
        std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(column_names_)),
        column_names_,
        query_info_,
        storage_snapshot_,
        makeLoopContext(context_))
        , column_names(column_names_)
        , processed_stage(processed_stage_)
        , inner_storage(std::move(inner_storage_))
        , inner_table_function_ast(std::move(inner_table_function_ast_))
        , max_block_size(max_block_size_)
        , num_streams(num_streams_)
{
}

Pipe ReadFromLoopStep::makePipe()
{
    return Pipe(std::make_shared<LoopSource>(
            column_names, query_info, storage_snapshot, context, processed_stage, inner_storage, inner_table_function_ast, max_block_size,
            num_streams, QueryExecutionCounters::makeScopeForPipelineBuiltLater("loop")));
}

void ReadFromLoopStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto pipe = makePipe();

    if (pipe.empty())
    {
        chassert(output_header != nullptr);
        pipe = Pipe(std::make_shared<NullSource>(output_header));
    }

    pipeline.init(std::move(pipe));
}

}

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Sources/RecursiveCTESource.h>

#include <Storages/IStorage.h>

#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>

#include <QueryPipeline/Chain.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/QueryExecutionCounters.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

#include <Core/Settings.h>

#include <algorithm>

namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 max_recursive_cte_evaluation_depth;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsBool use_strict_insert_block_limits;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TOO_DEEP_RECURSION;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

namespace
{

VectorWithMemoryTracking<TableNode *> collectTableNodesWithTemporaryTableName(const std::string & temporary_table_name, IQueryTreeNode * root)
{
    VectorWithMemoryTracking<TableNode *> result;

    VectorWithMemoryTracking<IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        auto * subtree_node = nodes_to_process.back();
        nodes_to_process.pop_back();

        auto * table_node = subtree_node->as<TableNode>();
        if (table_node && table_node->getTemporaryTableName() == temporary_table_name)
            result.push_back(table_node);

        for (auto & child : subtree_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }

    return result;
}

bool isEmptyRecursiveMember(const QueryTreeNodePtr & member)
{
    const auto * query = member->as<QueryNode>();
    if (!query)
        return false;

    const auto is_always_false = [](const QueryTreeNodePtr & condition)
    {
        return tryExtractConstantFromConditionNode(condition) == false;
    };

    const bool filtered_after_aggregation = is_always_false(query->getHaving()) || is_always_false(query->getQualify());
    if (!filtered_after_aggregation && !is_always_false(query->getWhere()))
        return false;

    /// `ORDER BY ... WITH FILL` can produce rows after filtering.
    if (std::ranges::any_of(query->getOrderBy().getNodes(), [](const QueryTreeNodePtr & sort_node)
        {
            return sort_node->as<SortNode &>().withFill();
        }))
        return false;

    if (filtered_after_aggregation)
        return true;

    /// An aggregate over empty input may produce a row for a group with no keys.
    if (query->isGroupByWithGroupingSets() || query->isGroupByWithRollup() || query->isGroupByWithCube())
        return false;

    if (!hasAggregateFunctionNodes(member))
        return true;

    /// The planner can remove constant grouping keys. An ordinary group with a non-constant key needs input rows.
    return std::ranges::any_of(query->getGroupBy().getNodes(), [](const QueryTreeNodePtr & key)
    {
        return !key->as<ConstantNode>();
    });
}

}

class RecursiveCTEChunkGenerator
{
public:
    RecursiveCTEChunkGenerator(SharedHeader header_, QueryTreeNodePtr recursive_cte_union_node_, String repeated_build_scope_name_)
        : header(std::move(header_))
        , recursive_cte_union_node(std::move(recursive_cte_union_node_))
        , repeated_build_scope_name(std::move(repeated_build_scope_name_))
    {
        auto & recursive_cte_union_node_typed = recursive_cte_union_node->as<UnionNode &>();
        chassert(recursive_cte_union_node_typed.hasRecursiveCTETable());

        auto & recursive_cte_table = recursive_cte_union_node_typed.getRecursiveCTETable();

        const auto & queries = recursive_cte_union_node_typed.getQueries().getNodes();
        size_t recursive_cte_union_node_queries_size = queries.size();
        chassert(recursive_cte_union_node_queries_size > 1);

        const auto & cte_name = recursive_cte_union_node_typed.getCTEName();
        recursive_table_nodes = collectTableNodesWithTemporaryTableName(cte_name, recursive_cte_union_node.get());
        if (recursive_table_nodes.empty())
        {
            /// Folding a recursive member's filter to false can remove its only reference to the working table.
            anchor_only = std::all_of(queries.begin() + 1, queries.end(), isEmptyRecursiveMember);
            if (!anchor_only)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "UNION query {} is not recursive", recursive_cte_union_node->formatASTForErrorMessage());
        }

        non_recursive_query = queries[0];
        recursive_query = queries[1];

        if (recursive_cte_union_node_queries_size > 2)
        {
            auto working_union_query = std::make_shared<UnionNode>(recursive_cte_union_node_typed.getMutableContext(),
                recursive_cte_union_node_typed.getUnionMode());
            auto & working_union_query_subqueries = working_union_query->getQueries().getNodes();

            for (size_t i = 1; i < recursive_cte_union_node_queries_size; ++i)
                working_union_query_subqueries.push_back(queries[i]);

            recursive_query = std::move(working_union_query);
        }

        recursive_query_context = recursive_query->as<QueryNode>() ? recursive_query->as<QueryNode &>().getMutableContext() :
            recursive_query->as<UnionNode &>().getMutableContext();

        const auto & recursive_query_projection_columns = recursive_query->as<QueryNode>() ? recursive_query->as<QueryNode &>().getProjectionColumns() :
            recursive_query->as<UnionNode &>().computeProjectionColumns();

        if (recursive_cte_table->columns.size() != recursive_query_projection_columns.size())
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Recursive CTE subquery {}. Expected projection columns to have same size in recursive and non recursive subquery.",
            recursive_cte_union_node->formatASTForErrorMessage());

        working_temporary_table_holder = recursive_cte_table->holder;
        working_temporary_table_storage = recursive_cte_table->storage;

        intermediate_temporary_table_holder = std::make_shared<TemporaryTableHolder>(
            recursive_query_context,
            ColumnsDescription{NamesAndTypesList{recursive_cte_table->columns.begin(), recursive_cte_table->columns.end()}},
            ConstraintsDescription{},
            nullptr /*query*/,
            true /*create_for_global_subquery*/);
        intermediate_temporary_table_storage = intermediate_temporary_table_holder->getTable();
    }

    Chunk generate()
    {
        Chunk current_chunk;

        while (!finished)
        {
            if (!executor.has_value())
                buildStepExecutor();

            while (current_chunk.getNumRows() == 0 && executor->pull(current_chunk))
            {
            }

            read_rows_during_recursive_step += current_chunk.getNumRows();

            if (current_chunk.getNumRows() > 0)
                break;

            executor.reset();

            if (anchor_only || read_rows_during_recursive_step == 0)
            {
                finished = true;
                truncateTemporaryTable(intermediate_temporary_table_storage);
                continue;
            }

            read_rows_during_recursive_step = 0;

            for (auto & recursive_table_node : recursive_table_nodes)
                recursive_table_node->updateStorage(intermediate_temporary_table_storage, recursive_query_context);

            truncateTemporaryTable(working_temporary_table_storage);

            std::swap(intermediate_temporary_table_holder, working_temporary_table_holder);
            std::swap(intermediate_temporary_table_storage, working_temporary_table_storage);
        }

        return current_chunk;
    }

private:
    void buildStepExecutor()
    {
        const auto & recursive_subquery_settings = recursive_query_context->getSettingsRef();

        if (recursive_step > recursive_subquery_settings[Setting::max_recursive_cte_evaluation_depth])
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Maximum recursive CTE evaluation depth ({}) exceeded, during evaluation of {}. Consider raising "
                "max_recursive_cte_evaluation_depth setting.",
                recursive_subquery_settings[Setting::max_recursive_cte_evaluation_depth].value,
                recursive_cte_union_node->formatASTForErrorMessage());

        const bool is_recursive_member = recursive_step > 0;
        auto & query_to_execute = is_recursive_member ? recursive_query : non_recursive_query;
        ++recursive_step;

        SelectQueryOptions select_query_options;

        const auto & recursive_table_name = recursive_cte_union_node->as<UnionNode &>().getCTEName();
        recursive_query_context->addOrUpdateExternalTable(recursive_table_name, working_temporary_table_holder);

        auto interpreter = std::make_unique<InterpreterSelectQueryAnalyzer>(query_to_execute, recursive_query_context, select_query_options);

        QueryPipelineBuilder pipeline_builder;
        {
            /// Mark the region, so that the joins of the recursive member are counted once instead of
            /// once per iteration. The non-recursive member stays outside: it is built once, and sharing
            /// the scope would make the joins of both members share ordinals and hide one of them.
            std::optional<QueryExecutionCounters::RepeatedPipelineBuildScope> repeated_build_scope;
            if (is_recursive_member)
                repeated_build_scope.emplace(repeated_build_scope_name);

            pipeline_builder = interpreter->buildQueryPipeline();
        }

        pipeline_builder.addSimpleTransform([&](const SharedHeader & in_header)
        {
            return std::make_shared<MaterializingTransform>(in_header);
        });

        auto convert_to_temporary_tables_header_actions_dag = ActionsDAG::makeConvertingActions(
            pipeline_builder.getHeader().getColumnsWithTypeAndName(),
            header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            interpreter->getContext());
        auto convert_to_temporary_tables_header_actions = std::make_shared<ExpressionActions>(std::move(convert_to_temporary_tables_header_actions_dag));
        pipeline_builder.addSimpleTransform([&](const SharedHeader & input_header)
        {
            return std::make_shared<ExpressionTransform>(input_header, convert_to_temporary_tables_header_actions);
        });

        /// Squash small chunks before writing them into the intermediate table. A recursive step
        /// writes one block per produced chunk, and the next step reads the working table block by
        /// block, so without squashing a step that produces many small chunks leaves many tiny
        /// blocks behind and the read of the next step degrades.
        ///
        /// The settings for the thresholds are modeled after the corresponding settings for INSERT.
        bool prefers_large_blocks = intermediate_temporary_table_storage->prefersLargeBlocks();
        size_t squashing_min_block_size_rows = prefers_large_blocks
            ? recursive_subquery_settings[Setting::min_insert_block_size_rows]
            : recursive_subquery_settings[Setting::max_block_size];
        size_t squashing_min_block_size_bytes = prefers_large_blocks
            ? recursive_subquery_settings[Setting::min_insert_block_size_bytes]
            : 0;

        /// `addChain` below resizes to a single-stream anyway, so squash to a single stream here too.
        /// If we wouldn't do that then each of the parallel streams reading the working
        /// table would only squash their own chunks.
        pipeline_builder.resize(1);
        pipeline_builder.addSimpleTransform([&](const SharedHeader & in_header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            /// Totals and extremes are dropped by the sink below anyways
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;

            return std::make_shared<SquashingTransform>(
                in_header,
                squashing_min_block_size_rows,
                squashing_min_block_size_bytes,
                recursive_subquery_settings[Setting::max_insert_block_size],
                recursive_subquery_settings[Setting::max_insert_block_size_bytes],
                recursive_subquery_settings[Setting::use_strict_insert_block_limits]);
        });

        const auto metadata_snapshot = intermediate_temporary_table_storage->getInMemoryMetadataPtr(recursive_query_context, false);
        auto intermediate_temporary_table_storage_sink = intermediate_temporary_table_storage->write(
            {},
            metadata_snapshot,
            recursive_query_context,
            false /*async_insert*/);

        pipeline_builder.addChain(Chain(std::move(intermediate_temporary_table_storage_sink)));

        pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline_builder));
        pipeline.setProgressCallback(recursive_query_context->getProgressCallback());
        pipeline.setProcessListElement(recursive_query_context->getProcessListElement());

        executor.emplace(pipeline);
    }

    void truncateTemporaryTable(StoragePtr & temporary_table)
    {
        /// TODO: Support proper locking
        TableExclusiveLockHolder table_exclusive_lock;
        const auto metadata_snapshot = temporary_table->getInMemoryMetadataPtr(recursive_query_context, false);
        temporary_table->truncate({},
            metadata_snapshot,
            recursive_query_context,
            table_exclusive_lock);
    }

    SharedHeader header;
    QueryTreeNodePtr recursive_cte_union_node;
    VectorWithMemoryTracking<TableNode *> recursive_table_nodes;

    QueryTreeNodePtr non_recursive_query;
    QueryTreeNodePtr recursive_query;
    String repeated_build_scope_name;

    ContextMutablePtr recursive_query_context;

    TemporaryTableHolderPtr working_temporary_table_holder;
    StoragePtr working_temporary_table_storage;

    TemporaryTableHolderPtr intermediate_temporary_table_holder;
    StoragePtr intermediate_temporary_table_storage;

    QueryPipeline pipeline;
    std::optional<PullingAsyncPipelineExecutor> executor;

    size_t recursive_step = 0;
    size_t read_rows_during_recursive_step = 0;
    bool anchor_only = false;
    bool finished = false;
};

RecursiveCTESource::RecursiveCTESource(
    SharedHeader header, QueryTreeNodePtr recursive_cte_union_node_, String repeated_build_scope_name_)
    : ISource(header)
    , generator(std::make_unique<RecursiveCTEChunkGenerator>(
          std::move(header), std::move(recursive_cte_union_node_), std::move(repeated_build_scope_name_)))
{}

RecursiveCTESource::~RecursiveCTESource() = default;

Chunk RecursiveCTESource::generate()
{
    return generator->generate();
}

}

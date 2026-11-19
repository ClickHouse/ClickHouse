#include <Interpreters/DirectJoinMergeTreeEntity.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Set.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>
#include <Common/logger_useful.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ColumnsHashing.h>
#include <Common/Arena.h>
#include <Planner/Utils.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/ArenaAllocator.h>
#include <Common/ProfileEvents.h>
#include <Functions/CastOverloadResolver.h>
#include <Common/typeid_cast.h>


namespace ProfileEvents
{
    extern const Event JoinBuildTableRowCount;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The read of the lookup plan, if the key of the lookup is the first primary key column of its table,
/// so that the index analysis of a lookup selects the granules around its keys. Otherwise nullptr.
const ReadFromMergeTree * findReadByFirstPrimaryKeyColumn(const QueryPlan & lookup_plan, const ActionsDAG & filter_dag)
{
    /// The input column the output `name` of the expression is, or nullptr if it is computed.
    auto find_source_column = [](const ActionsDAG & dag, const String & name) -> const ActionsDAG::Node *
    {
        const auto * node = dag.tryFindInOutputs(name);
        while (node && node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.front();
        return node && node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
    };

    const auto * key = find_source_column(filter_dag, filter_dag.getOutputs().front()->result_name);
    if (!key)
        return nullptr;
    String column = key->result_name;

    const auto * node = lookup_plan.getRootNode();
    for (; node->children.size() == 1; node = node->children.front())
    {
        const ActionsDAG * expression = nullptr;
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get()))
            expression = &expression_step->getExpression();
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(node->step.get()))
            expression = &filter_step->getExpression();
        else
            return nullptr;

        const auto * source = find_source_column(*expression, column);
        if (!source)
            return nullptr;
        column = source->result_name;
    }

    const auto * reading = typeid_cast<const ReadFromMergeTree *>(node->step.get());
    if (!reading || !node->children.empty())
        return nullptr;

    const auto & primary_key_columns = reading->getStorageMetadata()->getPrimaryKey().column_names;
    return !primary_key_columns.empty() && primary_key_columns.front() == column ? reading : nullptr;
}

}

DirectJoinMergeTreeEntity::DirectJoinMergeTreeEntity(
        QueryPlan && lookup_plan_,
        ActionsDAG filter_dag_,
        ContextPtr context_)
    : lookup_plan(std::move(lookup_plan_))
    , filter_dag(std::move(filter_dag_))
    , context(context_)
    , plan_optimization_settings(context)
    , pipeline_build_settings(context)
    , keys_batching(KeysBatching::Batch)
    , log(getLogger("DirectJoinMergeTreeEntity"))
{
    if (filter_dag.getOutputs().size() != 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Direct join with merge tree supports only single-column key");

    /// Without the index every lookup reads the whole table. With it, a lookup reads at least a granule of every part
    /// its keys fall into, and the parts usually cover the same keys: more lookups than the largest part has granules
    /// would read the same granules.
    if (const auto * reading = findReadByFirstPrimaryKeyColumn(lookup_plan, filter_dag))
    {
        keys_batching = KeysBatching::BatchByRanges;
        for (const auto & part : reading->getParts())
            max_parallel_lookups = std::max(max_parallel_lookups, part.data_part->index_granularity->getMarksCountWithoutFinal());
    }

    /// The per-key-batch lookup read is stamped `disableQueryConditionCache` at plan time because its
    /// hand-built filter has one identity for every batch, and that stamp is not part of a serialized read.
    plan_optimization_settings.enable_parallel_replicas = false;
}

Names DirectJoinMergeTreeEntity::getPrimaryKey() const
{
    return filter_dag.getNames();
}

Block DirectJoinMergeTreeEntity::getSampleBlock(const Names & required_columns) const
{
    const auto & sample_block = lookup_plan.getCurrentHeader();

    if (required_columns.empty())
        return *sample_block;

    Block result_block;
    for (const auto & column_name : required_columns)
        result_block.insert(sample_block->getByName(column_name));

    return result_block;
}

static std::unique_ptr<FilterStep> buildFilterStepWithIn(const ColumnWithTypeAndName & key_column, ActionsDAG filter_dag, const SharedHeader & source_header)
{
    if (filter_dag.getOutputs().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Filter DAG for DirectJoinMergeTreeEntity must have single output, got DAG: {}", filter_dag.dumpDAG());

    const auto * key_node = filter_dag.getOutputs().front();

    DataTypePtr set_type = std::make_shared<DataTypeSet>();
    auto future_set = std::make_shared<FutureSetFromTuple>(CityHash_v1_0_2::uint128{}, ASTPtr{}, ColumnsWithTypeAndName{key_column}, false, SizeLimits{});

    auto set_column = ColumnConst::create(ColumnSet::create(1, future_set), 0);
    const auto * set_node = &filter_dag.addColumn(std::move(set_column), std::move(set_type), "__set");

    auto in_function = FunctionFactory::instance().get("in", nullptr);
    const auto * filter_node = &filter_dag.addFunction(in_function, {key_node, set_node}, {});

    auto actions_for_filter = ActionsDAG::createActionsForConjunction({filter_node}, source_header->getColumnsWithTypeAndName());
    if (!actions_for_filter)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to create actions for filter push down in DirectJoinMergeTreeEntity");

    auto filter_column_name = actions_for_filter->dag.getOutputs().at(actions_for_filter->filter_pos)->result_name;

    auto filter_step = std::make_unique<FilterStep>(source_header, std::move(actions_for_filter->dag), filter_column_name, actions_for_filter->remove_filter);
    filter_step->setStepDescription("Filter by join keys");
    return filter_step;
}

Chunk DirectJoinMergeTreeEntity::executePlan(QueryPlan & plan) const
{
    /// `buildQueryPipeline` optimizes internally, which also lets it decide the
    /// distributed-to-local fallback before the optimization passes.
    auto pipeline_builder = plan.buildQueryPipeline(plan_optimization_settings, pipeline_build_settings);
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*pipeline_builder));

    pipeline.setProgressCallback([](const auto & progress) { ProfileEvents::increment(ProfileEvents::JoinBuildTableRowCount, progress.read_rows); });

    PullingPipelineExecutor executor(pipeline);

    Chunk result_chunk;
    Block result_block;

    while (executor.pull(result_block))
    {
        if (!result_chunk)
        {
            /// Materialize columns to ensure consistent types across blocks
            /// (e.g., ColumnConst or ColumnSparse may appear in some blocks but not others).
            auto columns = result_block.getColumns();
            for (auto & col : columns)
                col = col->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
            result_chunk = Chunk(std::move(columns), result_block.rows());
        }
        else
        {
            size_t total_rows = result_chunk.getNumRows() + result_block.rows();
            auto columns = result_chunk.detachColumns();
            const auto & new_columns = result_block.getColumns();

            for (size_t i = 0; i < columns.size(); ++i)
            {
                auto new_col = new_columns[i]->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
                auto mutable_col = IColumn::mutate(std::move(columns[i]));
                mutable_col->insertRangeFrom(*new_col, 0, new_col->size());
                columns[i] = std::move(mutable_col);
            }

            result_chunk.setColumns(std::move(columns), total_rows);
        }
    }

    return result_chunk;
}

/// The type default differs from the column zero for an `Enum` (its smallest value) and for composites containing one.
static void insertTypeDefaults(IColumn & column, const IDataType & type, size_t count)
{
    if (type.isDefaultInsertTrivial())
        column.insertManyDefaults(count);
    else
        type.insertManyDefaultsInto(column, count);
}

Chunk DirectJoinMergeTreeEntity::getByKeys(
    const ColumnsWithTypeAndName & keys,
    const Names & required_columns,
    PaddedPODArray<UInt8> & out_null_map,
    IColumn::Offsets & out_offsets) const
{
    if (keys.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "DirectJoinMergeTreeEntity only supports single-column keys, got: [{}]", Block(keys).dumpStructure());

    if (!lookup_plan.isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query plan for direct join is not initialized");

    auto sample_block = getSampleBlock(required_columns);

    const size_t num_keys = keys[0].column->size();
    if (num_keys == 0)
        return Chunk(sample_block.cloneEmptyColumns(), 0);

    if (filter_dag.getOutputs().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Filter DAG must have single output");

    QueryPlan plan = lookup_plan.clone();
    plan.addStep(buildFilterStepWithIn(keys[0], filter_dag.clone(), plan.getCurrentHeader()));

    const String & key_column_name = filter_dag.getOutputs().front()->result_name;
    auto plan_header = plan.getCurrentHeader();
    size_t key_column_idx = plan_header->getPositionByName(key_column_name);
    auto header_key_column = plan_header->getByPosition(key_column_idx);

    /// We need to convert key type to common type to perform comparison via hash map.
    FunctionBasePtr func_cast = nullptr;
    if (!header_key_column.type->equals(*keys[0].type))
        /// Left key type expected to be supertype of columns from left and right sides.
        /// It's checked during analysis and planning.
        /// So, here we expect that column from right side can be safely casted to that supertype.
        func_cast = createInternalCast(header_key_column, keys[0].type, CastType::accurate, {}, context);

    auto found_chunk = executePlan(plan);

    out_offsets.clear();
    if (!found_chunk)
    {
        auto result_columns = sample_block.cloneEmptyColumns();
        for (size_t i = 0; i < result_columns.size(); ++i)
            insertTypeDefaults(*result_columns[i], *sample_block.getByPosition(i).type, num_keys);
        out_null_map.resize_fill(num_keys, 0);
        return Chunk(std::move(result_columns), num_keys);
    }

    size_t num_found_rows = found_chunk.getNumRows();

    auto found_key_column = found_chunk.getColumns()[key_column_idx];
    if (func_cast)
    {
        found_key_column = func_cast->execute(
            ColumnsWithTypeAndName{{found_key_column, header_key_column.type, ""}},
            keys[0].type, found_key_column->size(), false);
    }

    using IndexPositions = PODArray<UInt64, 4, AlignedArenaAllocator<sizeof(UInt64)>>;

    /// Build a hash map from result keys to their row indices using ColumnsHashing
    using Map = HashMap<UInt128, IndexPositions, UInt128TrivialHash>;
    using Method = ColumnsHashing::HashMethodHashed<typename Map::value_type, typename Map::mapped_type, false>;

    Map key_to_rows;
    Arena pool;

    Method method({found_key_column.get()}, {}, nullptr);
    for (size_t i = 0; i < num_found_rows; ++i)
    {
        auto emplace_result = method.emplaceKey(key_to_rows, i, pool);
        auto & row_list = emplace_result.getMapped();
        row_list.push_back(i, &pool);
    }
    /// All values inserted, can release the column
    found_key_column.reset();

    Method key_getter({keys[0].column.get()}, {}, nullptr);

    out_offsets.reserve(num_keys);
    out_null_map.reserve(num_keys);

    const auto & found_columns = found_chunk.mutateColumns();

    auto selector = ColumnUInt64::create();
    auto & selector_data = selector->getData();
    selector_data.reserve(num_keys);

    for (size_t i = 0; i < num_keys; ++i)
    {
        auto find_result = key_getter.findKey(key_to_rows, i, pool);

        if (find_result.isFound())
        {
            /// Key found, add all matching row indices
            const auto & matching_rows = find_result.getMapped();
            for (size_t row_idx : matching_rows)
            {
                selector_data.push_back(row_idx);
                out_null_map.push_back(true);
            }
        }
        else
        {
            /// Key not found: use sentinel index pointing to default values appended below
            selector_data.push_back(num_found_rows);
            out_null_map.push_back(false);
        }

        out_offsets.push_back(selector_data.size());
    }

    /// Append default values to each result column to handle not found keys.
    /// These serve as the target for the sentinel index (num_found_rows) used when keys are not found.
    for (size_t i = 0; i < found_columns.size(); ++i)
        insertTypeDefaults(*found_columns[i], *plan_header->getByPosition(i).type, 1);

    /// Remap `found_columns` (in `plan_header` order) into `sample_block` order so the result
    /// matches the schema the caller expects. `sample_block` already encodes the empty-means-all
    /// contract: when `required_columns` is empty it is the full plan header, otherwise it is the
    /// requested subset in the requested order.
    const auto & result_names = sample_block.getNames();
    MutableColumns result_columns;
    result_columns.reserve(result_names.size());
    for (const auto & column_name : result_names)
    {
        size_t plan_idx = plan_header->getPositionByName(column_name);
        result_columns.push_back(IColumn::mutate(found_columns[plan_idx]->index(*selector, 0)));
    }

    return Chunk(std::move(result_columns), out_offsets[out_offsets.size() - 1]);
}

}

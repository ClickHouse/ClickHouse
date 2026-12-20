#include <gtest/gtest.h>

#include <Core/ProtocolDefines.h>
#include <Core/QueryPlanSerializationCapabilities.h>
#include <Core/Settings.h>
#include <Core/SerializationVersions.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/BroadcastReceiveStep.h>
#include <Processors/QueryPlan/BroadcastSendStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherReceiveStep.h>
#include <Processors/QueryPlan/GatherSendStep.h>
#include <Processors/QueryPlan/MergeRuntimeFiltersStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/ObjectFilterStep.h>
#include <Processors/QueryPlan/ReadFromTableFunctionStep.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/ShuffleReceiveStep.h>
#include <Processors/QueryPlan/ShuffleSendStep.h>
#include <Processors/QueryPlan/ShuffleStep.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <IO/SharedThreadPools.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/System/StorageSystemNumbers.h>
#include <Storages/System/StorageSystemOne.h>
#include <Common/ThreadStatus.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/tests/gtest_register_query_plan_steps.h>
#include <Storages/MemorySettings.h>
#include <Storages/StorageMemory.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/tests/gtest_global_register.h>
#include <base/clickhouseGetEnv.h>

#include <algorithm>
#include <filesystem>
#include <set>
#include <string_view>

/// The serialized query plans of every released version must keep their bytes: a server of that release writes and
/// reads exactly these bytes. The plans below are stored in `query_plan_golden/v<version>.inc`, one file per version.
/// The test reads every stored plan and writes it again at the same version, and the bytes must be the same.
/// So a change to the planner does not change the stored plans, but a change to the encoding of a version does.
///
/// A file of a version that is not released yet can change: regenerate it with
///     QUERY_PLAN_GOLDEN_GENERATE=<repository>/src/Processors/QueryPlan/tests/query_plan_golden \
///     QUERY_PLAN_GOLDEN_VERSIONS=<version>[,<version>...] \
///     unit_tests_dbms --gtest_filter='QueryPlanSerializationGolden.*'
/// Without `QUERY_PLAN_GOLDEN_VERSIONS`, the files of all supported versions are written. The file of a released version
/// must never change: the style check (`ci/jobs/scripts/query_plan_golden.py`) checks it. See the rules above
/// `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` in `ProtocolDefines.h`.

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace DB::Setting
{
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
}

namespace
{

struct GoldenPlan
{
    UInt64 version;
    std::string_view name;
    std::string_view hex;
};

/// The first element only makes the array not empty.
constexpr GoldenPlan golden_plans[] = {
    {0, "", ""},
#include <Processors/QueryPlan/tests/query_plan_golden/versions.inc>
};

QueryPlan planQuery(std::string_view query, bool physical = false);

QueryPlan buildReadNothing();
QueryPlan buildReadFromTableFunction();
QueryPlan buildBlocksMarshalling();
QueryPlan buildShuffle();
QueryPlan buildMergingAggregated();
QueryPlan buildObjectFilter();
QueryPlan buildGatherToShuffle();
QueryPlan buildShuffleToBroadcast();
QueryPlan buildBroadcastToGather();
QueryPlan buildMergeRuntimeFilters();

/// The plans to store: one plan from `query`, or from `build` for a step that no query plans in this test (an exchange
/// between the stages of a distributed query, a read from `MergeTree`). Together they must have every registered step
/// (see `StoredPlansHaveEveryStep`). Add a plan for a new step or a new setting, and generate the files of the versions
/// that are not released. Never change or remove a plan: the files of the released versions keep it.
struct PlanToStore
{
    std::string_view name;
    std::string_view query;
    QueryPlan (*build)() = nullptr;
    /// Plan the query with the physical reads of the storages (`build_logical_plan = false`), as plan-based parallel
    /// replicas and `make_distributed_plan` do.
    bool physical = false;

    QueryPlan make() const { return build ? build() : planQuery(query, physical); }
};

const PlanToStore plans_to_store[] = {
    {"aggregation",
     "SELECT k % 7 AS g, count(), sum(v), avg(v), uniqExact(s), groupArray(d), argMax(s, v) FROM t1 INNER JOIN t2 USING (k) "
     "WHERE v > 0.5 GROUP BY g WITH TOTALS HAVING count() > 1 ORDER BY g DESC LIMIT 5 OFFSET 1 "
     "SETTINGS max_bytes_before_external_group_by = 1000000, group_by_two_level_threshold = 1000"},
    {"group_by_modifiers",
     "SELECT k % 3 AS a, k % 5 AS b, grouping(a), count() FROM t1 GROUP BY ROLLUP(a, b) "
     "UNION ALL SELECT k % 3 AS a, k % 5 AS b, grouping(b), count() FROM t1 GROUP BY CUBE(a, b) "
     "UNION ALL SELECT k % 3 AS a, k % 5 AS b, 0, count() FROM t1 GROUP BY GROUPING SETS ((a), (b), ())"},
    {"joins",
     "SELECT t1.k, t2.v, t3.s FROM t1 LEFT JOIN t2 ON t1.k = t2.k AND t2.v > 1 FULL JOIN t1 AS t3 ON t3.k = t2.k "
     "SETTINGS join_algorithm = 'hash', join_use_nulls = 1, max_bytes_in_join = 100000000"},
    {"window",
     "SELECT k, d, row_number() OVER (PARTITION BY k % 3 ORDER BY d), sum(k) OVER (ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), "
     "count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 3 DAY PRECEDING AND CURRENT ROW), lagInFrame(s) OVER w FROM t1 "
     "WINDOW w AS (PARTITION BY s ORDER BY k)"},
    {"distinct_limit_by",
     "SELECT DISTINCT k % 10, s FROM t1 ORDER BY 1, 2 LIMIT 2 BY s LIMIT 100 "
     "SETTINGS max_bytes_before_external_sort = 10000000, distinct_overflow_mode = 'throw', max_rows_in_distinct = 1000000"},
    {"sorting_with_fill",
     "SELECT k, d, s FROM t1 ORDER BY k WITH FILL FROM 0 TO 100 STEP 10, d WITH FILL STEP INTERVAL 1 DAY INTERPOLATE (s AS s || 'x')"},
    {"sets_and_array_join",
     "SELECT k, x, arrayMap(y -> y * 2, arr) FROM (SELECT k, [k, k + 1] AS arr FROM t1) ARRAY JOIN arr AS x "
     "WHERE k IN (SELECT k FROM t2 WHERE v > 1) AND k NOT IN (1, 2, 3) AND (k, k) IN ((5, 5), (6, 6))"},
    {"set_operations",
     "(SELECT k FROM t1 INTERSECT DISTINCT SELECT k FROM t2) EXCEPT DISTINCT SELECT k FROM t1 WHERE k > 10 "
     "UNION DISTINCT SELECT number FROM t1 ARRAY JOIN [1, 2] AS number"},
    {"limit_variants",
     "(SELECT k FROM t1 ORDER BY k OFFSET 3) UNION ALL (SELECT k FROM t1 ORDER BY k LIMIT -2) "
     "UNION ALL (SELECT k FROM t1 ORDER BY k LIMIT 2 OFFSET -3) UNION ALL (SELECT k FROM t1 ORDER BY k LIMIT 0.5) "
     "UNION ALL (SELECT k FROM t1 ORDER BY k LIMIT 3 OFFSET 0.25) UNION ALL (SELECT k FROM t1 ORDER BY k LIMIT -1 BY s)"},
    {"limit_range", "SELECT k FROM t1 ORDER BY k LIMIT 5 AFTER k >= 3 UNTIL k >= 15"},
    {"set_operations_all", "SELECT k FROM t1 INTERSECT ALL SELECT k FROM t2 EXCEPT ALL SELECT k FROM t1 WHERE k > 3"},
    {"extremes", "SELECT k, s FROM t1 SETTINGS extremes = 1, additional_result_filter = 'k > 1'"},
    {"read_from_merge_tree", "SELECT k FROM mt WHERE k > 0 SETTINGS max_threads = 4", nullptr, true},
    {"read_from_system_numbers", "SELECT number FROM numbers_table WHERE number > 3 SETTINGS max_threads = 4", nullptr, true},
    {"read_from_system_one", "SELECT dummy FROM one_table", nullptr, true},
    {"read_nothing", "", buildReadNothing},
    {"read_from_table_function", "", buildReadFromTableFunction},
    {"blocks_marshalling", "", buildBlocksMarshalling},
    {"shuffle", "", buildShuffle},
    {"merging_aggregated", "", buildMergingAggregated},
    {"object_filter", "", buildObjectFilter},
    {"exchange_gather_to_shuffle", "", buildGatherToShuffle},
    {"exchange_shuffle_to_broadcast", "", buildShuffleToBroadcast},
    {"exchange_broadcast_to_gather", "", buildBroadcastToGather},
    {"merge_runtime_filters", "", buildMergeRuntimeFilters},
};

/// The steps that no stored plan has, because a plan with them cannot be read and written again.
const std::set<String> steps_without_stored_plans = {
    /// It reads `system.one` and is read as `ReadFromPreparedSource`, which cannot be serialized. The same read is
    /// stored as `ReadFromSystemOne`.
    "ReadFromStorage",
};

constexpr auto database_name = "query_plan_serialization_golden";

/// A `MergeTree` table with one part: `ReadFromMergeTree::deserialize` finds the table by name, and reads nothing from a
/// table without parts. The data path is emptied first, so the table has the same part on every run.
StoragePtr makeMergeTree(const ContextMutablePtr & context)
{
    MainThreadStatus::getInstance();
    getActivePartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getOutdatedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getUnexpectedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getPartsCleaningThreadPool().initializeWithDefaultSettingsIfNotInitialized();

    const String relative_path = "store/query_plan_serialization_golden/";
    std::filesystem::remove_all(std::filesystem::path(context->getPath()) / relative_path);

    StorageInMemoryMetadata metadata;
    ColumnsDescription columns;
    columns.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
    metadata.setColumns(columns);
    auto order_by = makeASTFunction("tuple", make_intrusive<ASTIdentifier>("k"));
    metadata.sorting_key = KeyDescription::getKeyFromAST(order_by, metadata.columns, {}, context);
    metadata.primary_key = KeyDescription::getKeyFromAST(order_by, metadata.columns, {}, context);
    metadata.primary_key.definition_ast = nullptr;
    metadata.partition_key = KeyDescription::getKeyFromAST(nullptr, metadata.columns, {}, context);
    auto minmax_columns = metadata.getColumnsRequiredForPartitionKey();
    auto partition_key = metadata.partition_key.expression_list_ast->clone();
    metadata.minmax_count_projection.emplace(ProjectionDescription::getMinMaxCountProjection(
        columns, partition_key, minmax_columns, metadata.primary_key, metadata.sorting_key, &metadata.partition_key, context));

    auto storage = std::make_shared<StorageMergeTree>(
        StorageID(database_name, "mt"), relative_path, metadata, LoadingStrictnessLevel::ATTACH, context,
        /*date_column_name=*/ "", MergeTreeData::MergingParams{}, std::make_unique<MergeTreeSettings>(context->getMergeTreeSettings()));
    storage->startup();

    auto metadata_handle = storage->getInMemoryMetadataPtr(context, false);
    auto type = make_intrusive<DataTypeUInt64>();
    auto column = type->createColumn();
    column->insert(Field(UInt64(1)));
    Pipe pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(Block{ColumnWithTypeAndName(std::move(column), type, "k")})));
    /// The `MergeTree` sink reads the deduplication info of the chunk, which `InsertDependenciesBuilder` adds otherwise.
    pipe.addSimpleTransform([](const SharedHeader & header) -> ProcessorPtr { return std::make_shared<AddDeduplicationInfoTransform>(header); });
    QueryPipeline pipeline(std::move(pipe));
    pipeline.complete(storage->write(nullptr, metadata_handle, context, /*async_insert=*/ false));
    CompletedPipelineExecutor executor(pipeline);
    executor.execute();
    return storage;
}

ContextMutablePtr makeContext()
{
    static ContextMutablePtr context = []
    {
        tryRegisterFunctions();
        tryRegisterAggregateFunctions();
        tryRegisterWindowFunctions();
        tryRegisterAllPlanSteps();

        auto result = Context::createCopy(getContext().context);
        auto database = std::make_shared<DatabaseMemory>(database_name, result);
        auto add_table = [&](const String & name, NamesAndTypesList columns)
        {
            database->attachTable(result, name,
                std::make_shared<StorageMemory>(StorageID(database_name, name), ColumnsDescription{columns}, ConstraintsDescription{}, String{}, MemorySettings{}),
                {});
        };
        add_table("t1", {{"k", make_intrusive<DataTypeUInt64>()}, {"s", make_intrusive<DataTypeString>()}, {"d", make_intrusive<DataTypeDate>()}});
        add_table("t2", {{"k", make_intrusive<DataTypeUInt64>()}, {"v", make_intrusive<DataTypeFloat64>()}});
        database->attachTable(result, "numbers_table",
            std::make_shared<StorageSystemNumbers>(StorageID(database_name, "numbers_table"), /*multithreaded=*/ false, "number",
                /*limit=*/ UInt128(1000), /*offset=*/ 5, /*step=*/ 2),
            {});
        database->attachTable(result, "one_table", std::make_shared<StorageSystemOne>(StorageID(database_name, "one_table")), {});
        database->attachTable(result, "mt", makeMergeTree(result), {});
        DatabaseCatalog::instance().attachDatabase(database->getDatabaseName(), database);
        result->setCurrentDatabase(database_name);
        return result;
    }();
    return context;
}

QueryPlanSerializationChoice choiceOf(UInt64 version)
{
    return {.version = QueryPlanSerializationVersion(version), .format = QueryPlanSerializationFormat::Binary};
}

/// Plans the query the way an initiator plans the part that it sends to a shard (`createLocalPlan` with
/// `build_logical_plan`).
QueryPlan planQuery(std::string_view query, bool physical)
{
    auto context = Context::createCopy(makeContext());
    ParserQuery parser(query.data() + query.size());
    auto ast = parseQuery(parser, query.data(), query.data() + query.size(), "", 0, 1000, 1000000);

    /// As `executeQuery` does before planning.
    const auto & settings = context->getSettingsRef();
    SelectIntersectExceptQueryVisitor::Data intersect_except_data{
        settings[Setting::intersect_default_mode], settings[Setting::except_default_mode]};
    SelectIntersectExceptQueryVisitor{intersect_except_data}.visit(ast);
    NormalizeSelectWithUnionQueryVisitor::Data union_data{settings[Setting::union_default_mode]};
    NormalizeSelectWithUnionQueryVisitor{union_data}.visit(ast);

    auto options = SelectQueryOptions(QueryProcessingStage::Complete);
    options.build_logical_plan = !physical;
    return InterpreterSelectQueryAnalyzer(ast, context, options).extractQueryPlan();
}

String serializePlan(const QueryPlan & plan, UInt64 version)
{
    WriteBufferFromOwnString out;
    plan.serialize(out, choiceOf(version));
    out.finalize();
    return out.str();
}

SharedHeader makeHeader()
{
    return std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>()->createColumn(), make_intrusive<DataTypeUInt64>(), "k"),
        ColumnWithTypeAndName(make_intrusive<DataTypeString>()->createColumn(), make_intrusive<DataTypeString>(), "s")});
}

QueryPlan planOf(QueryPlanStepPtr step)
{
    QueryPlan plan;
    plan.addStep(std::move(step));
    return plan;
}

SortDescription sortByK()
{
    SortDescription description;
    description.emplace_back("k", /*direction=*/ -1, /*nulls_direction=*/ 1);
    return description;
}

template <typename Step>
const Step * findStep(const QueryPlan::Node & node)
{
    if (const auto * step = typeid_cast<const Step *>(node.step.get()))
        return step;
    for (const auto * child : node.children)
        if (const auto * step = findStep<Step>(*child))
            return step;
    return nullptr;
}

template <typename Step>
const Step & findStepOrThrow(const QueryPlan & plan)
{
    const auto * step = findStep<Step>(*plan.getRootNode());
    if (!step)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The planned query has no {}", typeid(Step).name());
    return *step;
}

QueryPlan buildReadNothing()
{
    return planOf(std::make_unique<ReadNothingStep>(makeHeader()));
}

QueryPlan buildReadFromTableFunction()
{
    auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>()->createColumn(), make_intrusive<DataTypeUInt64>(), "number")});
    return planOf(std::make_unique<ReadFromTableFunctionStep>(header, "numbers(10)", TableExpressionModifiers{}));
}

QueryPlan buildBlocksMarshalling()
{
    auto plan = buildReadNothing();
    plan.addStep(std::make_unique<BlocksMarshallingStep>(plan.getCurrentHeader()));
    return plan;
}

QueryPlan buildShuffle()
{
    auto plan = buildReadNothing();
    plan.addStep(std::make_unique<ShuffleStep>(
        plan.getCurrentHeader(), ShuffleStep::Key{.column_name = "k", .replace = true, .direction = -1}, /*limit=*/ 10, /*max_block_size=*/ 1000));
    return plan;
}

/// The parameters of the aggregation are taken from a planned query: they are too large to write here.
QueryPlan buildMergingAggregated()
{
    const auto planned = planQuery("SELECT k % 3 AS g, count(), sum(k), uniqExact(s) FROM t1 GROUP BY g");
    const auto & aggregating = findStepOrThrow<AggregatingStep>(planned);
    /// The input of the merge is the aggregation states, as a shard sends them.
    auto states = std::make_shared<const Block>(aggregating.getParams().getHeader(*aggregating.getInputHeaders().front(), /*final=*/ false));
    /// The merge-only parameters, as the planner makes them for `MergingAggregated`.
    const auto & aggregation = aggregating.getParams();
    Aggregator::Params params(
        aggregation.keys, aggregation.aggregates, aggregation.overflow_row, aggregation.max_threads, aggregation.max_block_size,
        aggregation.min_hit_rate_to_use_consecutive_keys_optimization, aggregation.enable_packed_string_keys,
        aggregation.enable_fixed_and_packed_string_keys);
    auto plan = planOf(std::make_unique<ReadNothingStep>(states));
    plan.addStep(std::make_unique<MergingAggregatedStep>(
        plan.getCurrentHeader(), std::move(params),
        GroupingSetsParamsList{}, /*final=*/ true,
        /*memory_efficient_aggregation=*/ true, /*memory_efficient_merge_threads=*/ 2,
        /*should_produce_results_in_order_of_bucket_number=*/ false, /*max_block_size=*/ 1000,
        /*memory_bound_merging_max_block_bytes=*/ 0, /*memory_bound_merging_of_aggregation_results_enabled=*/ false));
    return plan;
}

QueryPlan buildObjectFilter()
{
    const auto planned = planQuery("SELECT k, s FROM t1 WHERE k > 5 AND s != 'a'");
    const auto & filter = findStepOrThrow<FilterStep>(planned);
    auto plan = planOf(std::make_unique<ReadNothingStep>(filter.getInputHeaders().front()));
    plan.addStep(std::make_unique<ObjectFilterStep>(plan.getCurrentHeader(), filter.getExpression().clone(), filter.getFilterColumnName()));
    return plan;
}

/// The middle stage of a distributed query: it receives the stream of one exchange and sends it to another one.
QueryPlan buildGatherToShuffle()
{
    auto plan = planOf(std::make_unique<GatherReceiveStep>(makeHeader(), "exchange_1", /*num_buckets=*/ 2, sortByK()));
    plan.addStep(std::make_unique<ShuffleSendStep>(plan.getCurrentHeader(), "exchange_2", Names{"k"}, /*num_buckets=*/ 4));
    return plan;
}

QueryPlan buildShuffleToBroadcast()
{
    auto plan = planOf(std::make_unique<ShuffleReceiveStep>(makeHeader(), "exchange_2", Strings{"0", "1", "2", "3"}));
    plan.addStep(std::make_unique<BroadcastSendStep>(plan.getCurrentHeader(), "exchange_3", /*num_buckets=*/ 2));
    return plan;
}

QueryPlan buildBroadcastToGather()
{
    auto plan = planOf(std::make_unique<BroadcastReceiveStep>(makeHeader(), "exchange_3", Strings{"0"}));
    RuntimeFilterBuildOptions options{
        .geometry = RuntimeFilterGeometry{.exact_values_limit = 1000, .bloom_filter_bytes = 4096, .bloom_filter_hash_functions = 3},
        .polarity = RuntimeFilterPolarity::Contains,
        .track_key_range = true,
        .distinct_keys_hint = 100,
        .distinct_keys_hint_matches_filter_key = true,
    };
    plan.addStep(std::make_unique<BuildRuntimeFilterStep>(
        plan.getCurrentHeader(), "k", make_intrusive<DataTypeUInt64>(), "runtime_filter_1", "k", std::move(options)));
    plan.addStep(std::make_unique<GatherSendStep>(plan.getCurrentHeader(), "exchange_4", sortByK()));
    return plan;
}

QueryPlan buildMergeRuntimeFilters()
{
    return planOf(std::make_unique<MergeRuntimeFiltersStep>(
        "runtime_filter_1", make_intrusive<DataTypeUInt64>(),
        RuntimeFilterGeometry{.exact_values_limit = 1000, .exact_bytes_limit = 4096, .bloom_filter_bytes = 4096, .bloom_filter_hash_functions = 3},
        "exchange_5", Strings{"0", "1"}, /*fan_in=*/ 2,
        VectorWithMemoryTracking<MergeRuntimeFiltersStep::Output>{{.exchange_id = "exchange_6", .destination_buckets = {"0"}}}));
}

/// Reads a stored plan and writes it again at its version.
String reserialize(const String & data, UInt64 version)
{
    auto context = makeContext();
    ReadBufferFromString in(data);
    auto plan_and_sets = QueryPlan::deserialize(in, context, /*max_type_complexity=*/ 0);
    EXPECT_TRUE(in.eof()) << "The stored plan has bytes after its end";
    return serializePlan(QueryPlan::makeSets(std::move(plan_and_sets), context), version);
}

void collectStepNames(const QueryPlan::Node & node, std::set<String> & names)
{
    names.insert(node.step->getSerializationName());
    for (const auto * child : node.children)
        collectStepNames(*child, names);
}

String fromHex(std::string_view hex)
{
    String result;
    result.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        result.push_back(static_cast<char>(unhex2(hex.data() + i)));
    return result;
}

String toHex(const String & data)
{
    String result;
    result.reserve(data.size() * 2);
    for (unsigned char c : data)
    {
        result.push_back(hexDigitLowercase(c >> 4));
        result.push_back(hexDigitLowercase(c & 0xF));
    }
    return result;
}

void writeVersionFile(const std::filesystem::path & dir, UInt64 version)
{
    /// Serialize every plan before the file is opened, so an error leaves the file as it was.
    WriteBufferFromOwnString text;
    writeString(fmt::format(
        "/// The serialized query plans of version {}. Generated by `gtest_query_plan_serialization_golden.cpp`.\n"
        "/// Do not edit. Never change this file once version {} is released.\n",
        version, version), text);
    for (const auto & plan_to_store : plans_to_store)
    {
        const auto & name = plan_to_store.name;
        String data;
        try
        {
            data = serializePlan(plan_to_store.make(), version);
        }
        catch (const Exception & e)
        {
            /// A plan that a peer of this version cannot read is not sent to it, so it is not stored for this version.
            if (e.code() != ErrorCodes::SUPPORT_IS_DISABLED && e.code() != ErrorCodes::NOT_IMPLEMENTED)
                throw;
            continue;
        }
        const String hex = toHex(data);
        writeString(fmt::format("{{{}, \"{}\",\n", version, name), text);
        constexpr size_t line_length = 160;
        for (size_t pos = 0; pos < hex.size(); pos += line_length)
            writeString(fmt::format("    \"{}\"\n", std::string_view(hex).substr(pos, line_length)), text);
        writeString("},\n", text);
    }
    text.finalize();

    WriteBufferFromFile out((dir / fmt::format("v{}.inc", version)).string());
    writeString(text.str(), out);
    out.finalize();
}

void writeIndexFile(const std::filesystem::path & dir)
{
    std::set<UInt64> versions;
    for (const auto & entry : std::filesystem::directory_iterator(dir))
    {
        /// `v<version>.inc`.
        const auto file_name = entry.path().filename().string();
        if (file_name.size() > 5 && file_name.starts_with("v") && file_name.ends_with(".inc")
            && std::all_of(file_name.begin() + 1, file_name.end() - 4, isNumericASCII))
            versions.insert(std::stoull(file_name.substr(1, file_name.size() - 5)));
    }

    WriteBufferFromFile out((dir / "versions.inc").string());
    writeString("/// The files of the stored query plans, one for each version. Generated by `gtest_query_plan_serialization_golden.cpp`.\n", out);
    for (const UInt64 version : versions)
        writeString(fmt::format("#include <Processors/QueryPlan/tests/query_plan_golden/v{}.inc>\n", version), out);
    out.finalize();
}

}

TEST(QueryPlanSerializationGolden, Generate)
{
    const char * dir = clickhouseGetEnv("QUERY_PLAN_GOLDEN_GENERATE");
    if (!dir)
        GTEST_SKIP() << "Set QUERY_PLAN_GOLDEN_GENERATE to the directory of the stored plans to write them";

    std::vector<UInt64> versions;
    if (const char * list = clickhouseGetEnv("QUERY_PLAN_GOLDEN_VERSIONS"))
    {
        std::string_view rest(list);
        while (!rest.empty())
        {
            const auto comma = rest.find(',');
            versions.push_back(std::stoull(String(rest.substr(0, comma))));
            rest = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
        }
    }
    else
    {
        for (UInt64 version = QueryPlanSerializationVersion::min; version <= QueryPlanSerializationVersion::max; ++version)
            versions.push_back(version);
    }

    for (const UInt64 version : versions)
    {
        ASSERT_GE(version, QueryPlanSerializationVersion::min);
        ASSERT_LE(version, QueryPlanSerializationVersion::max);
        writeVersionFile(dir, version);
    }
    writeIndexFile(dir);
}

TEST(QueryPlanSerializationGolden, StoredPlansKeepTheirBytes)
{
    if (clickhouseGetEnv("QUERY_PLAN_GOLDEN_GENERATE"))
        GTEST_SKIP() << "The stored plans are being written";

    std::set<UInt64> stored_versions;
    for (const auto & golden : golden_plans)
    {
        if (golden.version == 0)
            continue;
        stored_versions.insert(golden.version);
        SCOPED_TRACE(fmt::format("version {}, plan '{}'", golden.version, golden.name));

        /// A version below the minimum is not supported anymore: its file is deleted with the code of that version.
        ASSERT_GE(golden.version, QueryPlanSerializationVersion::min);
        ASSERT_LE(golden.version, QueryPlanSerializationVersion::max);

        const String stored = fromHex(golden.hex);
        ASSERT_FALSE(stored.empty());
        EXPECT_EQ(static_cast<UInt8>(stored[0]), golden.version);

        const String written = reserialize(stored, golden.version);
        if (written != stored)
        {
            size_t first = 0;
            while (first < written.size() && first < stored.size() && written[first] == stored[first])
                ++first;
            size_t differing = 0;
            for (size_t i = 0; i < written.size() && i < stored.size(); ++i)
                differing += written[i] != stored[i];
            const size_t begin = first > 32 ? first - 32 : 0;
            ADD_FAILURE() << "The bytes of the plan changed at byte " << first << ", " << differing << " bytes differ ("
                << stored.size() << " bytes stored, "
                << written.size() << " written).\nStored:  " << toHex(stored.substr(begin, 96))
                << "\nWritten: " << toHex(written.substr(begin, 96))
                << "\nIf the version is not released, regenerate its file (see the top of this file). "
                   "If it is released, gate the change by a new version";
        }
    }

    /// The release robot writes the file of a new version when it bumps the version (`bump_plan_version` in
    /// `ci/jobs/scripts/query_plan_golden.py`), so every supported version has one.
    for (UInt64 version = QueryPlanSerializationVersion::min; version <= QueryPlanSerializationVersion::max; ++version)
        EXPECT_TRUE(stored_versions.contains(version)) << "No stored plans of version " << version << ": generate them (see the top of this file)";
}

TEST(QueryPlanSerializationGolden, StoredPlansHaveEveryStep)
{
    if (clickhouseGetEnv("QUERY_PLAN_GOLDEN_GENERATE"))
        GTEST_SKIP() << "The stored plans are being written";

    std::set<String> stored_steps;
    for (const auto & golden : golden_plans)
    {
        if (golden.version != QueryPlanSerializationVersion::max)
            continue;
        const String stored = fromHex(golden.hex);
        ReadBufferFromString in(stored);
        auto plan_and_sets = QueryPlan::deserialize(in, makeContext(), /*max_type_complexity=*/ 0);
        collectStepNames(*plan_and_sets.plan.getRootNode(), stored_steps);
    }

    /// Only the steps of the server: other tests register their own test steps in the global registry.
    QueryPlanStepRegistry server_steps;
    QueryPlanStepRegistry::registerPlanSteps(server_steps);
    for (const auto & name : server_steps.getStepNames())
        EXPECT_TRUE(stored_steps.contains(name) || steps_without_stored_plans.contains(name))
            << "No stored plan of version " << QueryPlanSerializationVersion::max << " has the step " << name
            << ": add a plan with it to `plans_to_store`, and generate the stored plans (see the top of this file)";
}

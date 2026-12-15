#include <Interpreters/QueryLogIndexAnalysis.h>

#include <Core/Field.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Common/Exception.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/maskURIPassword.h>

#include <algorithm>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using Stage = QueryLogIndexAnalysisStage::Type;

DataTypePtr lowCardinalityString()
{
    return make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
}

/// A condition shows the constants the query compares the keys with, which may be anything the query has. String
/// literals cover the secret arguments that `system.query_log` hides, so everything from the first quote to the last
/// one is replaced with `?`: a quote inside a literal cannot be told from its end. The tokens of a `text` index are
/// quoted with `"`, so both quotes count. Then the credentials and the values the query hides are masked
/// (`maskSecretsInText`), and `query_masking_rules` are applied as to the `query` column of `system.query_log`.
String maskCondition(const String & condition)
{
    String masked = condition;
    const size_t first = masked.find_first_of("'\"");
    if (first != String::npos)
    {
        const size_t last = masked.find_last_of("'\"");
        masked = masked.substr(0, first) + '?' + masked.substr(last + 1);
    }

    maskSecretsInText(masked);
    if (const auto masker = SensitiveDataMasker::getInstance())
        masker->wipeSensitiveData(masked);
    return masked;
}

Stage toStage(PlanSkipIndexStage skip_stage)
{
    switch (skip_stage)
    {
        case PlanSkipIndexStage::Index: return Stage::Skip;
        case PlanSkipIndexStage::Combined: return Stage::CombinedSkip;
        case PlanSkipIndexStage::TopK: return Stage::TopK;
    }
}

Stage toStage(const PlanIndexStat & stat)
{
    switch (stat.type)
    {
        case PlanIndexType::MinMax: return Stage::MinMax;
        case PlanIndexType::Partition: return Stage::Partition;
        case PlanIndexType::Statistics: return Stage::Statistics;
        case PlanIndexType::PrimaryKey: return Stage::PrimaryKey;
        case PlanIndexType::PrimaryKeyExpand: return Stage::PrimaryKeyExpand;
        case PlanIndexType::NonIntersectingSplit: return Stage::NonIntersectingSplit;
        case PlanIndexType::Skip: return toStage(stat.skip_stage);
        case PlanIndexType::None: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The initial parts of an index analysis are not a stage of it");
}

QueryLogIndexAnalysisStage readTimeElement(Stage stage, const PlanReadTimeIndexStat & stat, bool with_conditions)
{
    QueryLogIndexAnalysisStage element;
    element.type = stage;
    element.index_name = stat.name;
    element.index_kind = stat.index_kind;
    if (with_conditions)
        element.condition = maskCondition(stat.condition);
    element.parts_before = stat.parts_before.load(std::memory_order_relaxed);
    element.parts_after = stat.parts_after.load(std::memory_order_relaxed);
    element.granules_before = stat.granules_before.load(std::memory_order_relaxed);
    element.granules_after = stat.granules_after.load(std::memory_order_relaxed);
    element.elapsed_us = stat.elapsed_us.load(std::memory_order_relaxed);
    return element;
}

/// The fields of the tuple of a stage, in the order of `QueryLogIndexAnalysisStage::toTupleField`.
struct TupleField
{
    String name;
    DataTypePtr type;
    String description;
};

const VectorWithMemoryTracking<TupleField> & tupleFields()
{
    static const VectorWithMemoryTracking<TupleField> fields = []
    {
        auto lc_string = lowCardinalityString();
        auto uint32 = make_intrusive<DataTypeUInt32>();
        auto uint64 = make_intrusive<DataTypeUInt64>();
        auto type = make_intrusive<DataTypeEnum8>(
            DataTypeEnum8::Values
            {
                {"MinMax",               static_cast<Int8>(Stage::MinMax)},
                {"Partition",            static_cast<Int8>(Stage::Partition)},
                {"Statistics",           static_cast<Int8>(Stage::Statistics)},
                {"PrimaryKey",           static_cast<Int8>(Stage::PrimaryKey)},
                {"PrimaryKeyExpand",     static_cast<Int8>(Stage::PrimaryKeyExpand)},
                {"Skip",                 static_cast<Int8>(Stage::Skip)},
                {"CombinedSkip",         static_cast<Int8>(Stage::CombinedSkip)},
                {"TopK",                 static_cast<Int8>(Stage::TopK)},
                {"NonIntersectingSplit", static_cast<Int8>(Stage::NonIntersectingSplit)},
                {"ReadTimeSkip",         static_cast<Int8>(Stage::ReadTimeSkip)},
                {"ReadTimeCombinedSkip", static_cast<Int8>(Stage::ReadTimeCombinedSkip)},
                {"RuntimeFilter",        static_cast<Int8>(Stage::RuntimeFilter)},
            });

        return VectorWithMemoryTracking<TupleField>
        {
            {"plan_step", uint64, "ID of the `ReadFromMergeTree` step in the query plan, unique within the query, the pipelines run apart from the main one included. The same as `plan_step` in `system.processors_profile_log`."},
            {"database", lc_string, "Database of the table that was read."},
            {"table", lc_string, "Table that was read."},
            {"position", uint32, "Position of the stage among the stages of the read, from 1, in the order they ran: the stages of the analysis before the read starts, then the ones applied while the data is read."},
            {"type", type,
                "The stage. `MinMax`: the `minmax` index of the partition key columns of the part. `Partition`: the partition key. "
                "`Statistics`: the column statistics, see `use_statistics_for_part_pruning`. `PrimaryKey`: the primary key. "
                "`PrimaryKeyExpand`: the granules added back to the result of the skip indexes for `FINAL`. `Skip`: one skip index. "
                "`CombinedSkip`: the skip indexes evaluated together for a condition with `OR`, see `use_skip_indexes_for_disjunctions`. "
                "`TopK`: the granules of `ORDER BY ... LIMIT` selected by a `minmax` skip index. "
                "`NonIntersectingSplit`: the split of the parts of a lazy `FINAL` into the ranges that intersect and the ones that do not. "
                "`ReadTimeSkip`: one skip index applied while the data is read, see `use_skip_indexes_on_data_read`. "
                "`ReadTimeCombinedSkip`: the skip indexes evaluated together for a condition with `OR` while the data is read. "
                "`RuntimeFilter`: the JOIN runtime filter applied while the data is read, by the primary key, the global row index and "
                "the skip indexes on its keys, see `enable_join_runtime_filters_index_analysis`."},
            {"index_name", lc_string, "Name of the skip index. Empty for the other stages."},
            {"index_kind", lc_string, "Type of the skip index: `minmax`, `set`, `bloom_filter`, `ngrambf_v1`, `tokenbf_v1`, `text`, `vector_similarity`, ... Empty for the other stages."},
            {"condition", make_intrusive<DataTypeString>(), "The condition the stage checked, as `EXPLAIN indexes = 1` shows it. String literals are replaced with `?`, and `query_masking_rules` are applied. Empty for the stages that have no condition of their own."},
            {"used_keys", make_intrusive<DataTypeArray>(lc_string), "The key columns the condition of the primary key, the partition key or the `minmax` index of the partition key uses, and the columns of the statistics."},
            {"search_algorithm", lc_string, "How the primary key found the ranges of a part: `binary search` or `generic exclusion search`. Empty for the other stages."},
            {"parts_before", uint64, "Parts the stage received. For a skip index, the parts that were left to it, as the indexes can run in a different order in each part."},
            {"parts_after", uint64, "Parts with granules left after the stage."},
            {"granules_before", uint64, "Granules (marks) the stage received."},
            {"granules_after", uint64, "Granules left after the stage."},
            {"elapsed_us", make_intrusive<DataTypeNullable>(uint64), "Time the stage took, in microseconds, summed over the threads that ran it, so it can be larger than the duration of the query. NULL for the stages that are not timed: `MinMax`, `Partition`, `CombinedSkip`, `PrimaryKeyExpand` and `NonIntersectingSplit`."},
            {"threads", uint32, "Number of threads the analysis of the primary key and the skip indexes ran in. 0 for the other stages."},
        };
    }();
    return fields;
}

}

DataTypePtr QueryLogIndexAnalysisStage::getDataType()
{
    DataTypes types;
    Names names;
    for (const auto & field : tupleFields())
    {
        types.push_back(field.type);
        names.push_back(field.name);
    }
    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(types, names));
}

String QueryLogIndexAnalysisStage::getDescription()
{
    String description
        = "The stages of the index analysis of every read from a `MergeTree` table the query executed on this server: the `minmax` "
          "index and the key of the partition, the column statistics, the primary key and every skip index, both the ones the analysis "
          "applies before the read starts and the ones applied while the data is read, with the parts and granules each stage received "
          "and left and the time it took. Filled when `log_index_analysis` is enabled (the default), and empty for `QueryStart` rows. "
          "A stage whose key had no condition and that dropped nothing, as the primary key of a query without `WHERE`, is left out. "
          "A skip index applied while the data is read (`use_skip_indexes_on_data_read`) has a `ReadTimeSkip` stage only, which counts "
          "the parts that were read. The granules that the running threshold of `ORDER BY ... LIMIT` skips while the data is read "
          "(`use_top_k_dynamic_filtering`) are not counted. With `per_part_index_stats` the skip indexes of the analysis are left out. "
          "The condition is left out for a query with secret arguments, credentials in its text or a match of `query_masking_rules`, "
          "and the condition and the keys for a read under a row policy. The reads of the "
          "pipelines that the query runs apart from its main one, the scalar subqueries and the `IN` subqueries whose sets are built "
          "for index analysis, are included. The counters are updated once per part and per index, never per row or per block. "
          "Each element is a named tuple: read a field of all the elements as a subcolumn, e.g. `index_analysis.index_name`, or one "
          "element per row with `ARRAY JOIN index_analysis AS i` and `i.granules_after`. The fields are:";
    for (const auto & field : tupleFields())
        description += fmt::format(" `{}` ({}): {}", field.name, field.type->getName(), field.description);
    return description;
}

Field QueryLogIndexAnalysisStage::toTupleField() const
{
    Tuple tuple;
    tuple.reserve(tupleFields().size());

    tuple.emplace_back(plan_step);
    tuple.emplace_back(database);
    tuple.emplace_back(table);
    tuple.emplace_back(position);
    tuple.emplace_back(static_cast<Int8>(type));
    tuple.emplace_back(index_name);
    tuple.emplace_back(index_kind);
    tuple.emplace_back(condition);
    Array keys;
    keys.reserve(used_keys.size());
    for (const auto & key : used_keys)
        keys.emplace_back(key);
    tuple.emplace_back(std::move(keys));
    tuple.emplace_back(search_algorithm);

    tuple.emplace_back(parts_before);
    tuple.emplace_back(parts_after);
    tuple.emplace_back(granules_before);
    tuple.emplace_back(granules_after);
    tuple.emplace_back(elapsed_us ? Field(*elapsed_us) : Field());
    tuple.emplace_back(threads);

    chassert(tuple.size() == tupleFields().size());
    return tuple;
}

bool QueryLogIndexAnalysisCollector::canLogConditions(const IAST & ast, std::string_view query, const NameToNameMap & query_parameters)
{
    /// As `QueryPlanLogCapture::canCapturePlan`: the secret arguments, which the `query` column hides by their position in
    /// the AST, and the masked texts can reach a condition transformed by constant folding into a value no rule matches.
    if (ast.hasSecretParts())
        return false;

    /// The `query` column hides credentials anywhere in the text, like the password in a URL in a string literal,
    /// which a condition can show transformed, as a number extracted from the URL.
    if (maskCredentialsInText(query))
        return false;
    /// The values of query parameters are substituted into the query, so a condition can show them as well.
    for (const auto & [name, value] : query_parameters)
        if (maskCredentialsInText(std::string_view(value)))
            return false;

    if (const auto masker = SensitiveDataMasker::getInstance())
    {
        if (masker->hasSensitiveData(query))
            return false;
        for (const auto & [name, value] : query_parameters)
            if (masker->hasSensitiveData(value))
                return false;
    }
    return true;
}

void QueryLogIndexAnalysisCollector::addAnalysis(
    UInt64 plan_step, const StorageID & storage_id, const PlanIndexStats & index_stats, bool hide_conditions)
{
    const bool read_with_conditions = with_conditions && !hide_conditions;

    QueryLogIndexAnalysis analysis;

    /// A stage that does not count what it received gets what the previous stage left.
    UInt64 parts_left = 0;
    UInt64 granules_left = 0;
    for (const auto & stat : index_stats)
    {
        const UInt64 parts_before = stat.num_parts_before.value_or(parts_left);
        const UInt64 granules_before = stat.num_granules_before.value_or(granules_left);
        parts_left = stat.num_parts_after;
        granules_left = stat.num_granules_after;

        if (stat.type == PlanIndexType::None)
            continue;

        /// With `per_part_index_stats` the skip indexes have a stage per part, which is too much for the log.
        if (!stat.part_name.empty())
            continue;

        /// The analysis keeps every granule for the index, which is applied while the data is read: see `ReadTimeSkip`.
        if (stat.applied_on_data_read)
            continue;

        /// The key had no condition: every read of the table has this stage, and it says nothing.
        const bool is_key = stat.type == PlanIndexType::MinMax || stat.type == PlanIndexType::Partition
            || stat.type == PlanIndexType::PrimaryKey;
        if (is_key && stat.used_keys.empty() && parts_before == stat.num_parts_after && granules_before == stat.num_granules_after)
            continue;

        QueryLogIndexAnalysisStage element;
        element.type = toStage(stat);
        if (stat.type == PlanIndexType::Skip && stat.skip_stage != PlanSkipIndexStage::Combined)
            element.index_name = stat.name;
        element.index_kind = stat.index_kind;
        if (read_with_conditions)
            element.condition = maskCondition(stat.condition);
        if (!hide_conditions)
            element.used_keys.assign(stat.used_keys.begin(), stat.used_keys.end());
        element.search_algorithm = toString(stat.search_algorithm);
        element.parts_before = parts_before;
        element.parts_after = stat.num_parts_after;
        element.granules_before = granules_before;
        element.granules_after = stat.num_granules_after;
        element.elapsed_us = stat.elapsed_us;
        element.threads = static_cast<UInt32>(stat.num_threads);
        analysis.push_back(std::move(element));
    }

    if (analysis.empty())
        return;

    std::lock_guard lock(mutex);
    if (reads.size() >= max_reads)
        return;
    reads.push_back(Read{
        .plan_step = plan_step,
        .database = storage_id.database_name,
        .table = storage_id.table_name,
        .analysis = std::move(analysis),
        .read_time_stats = nullptr,
        .with_conditions = read_with_conditions});
}

void QueryLogIndexAnalysisCollector::addReadTimeStats(
    UInt64 plan_step, const StorageID & storage_id, PlanReadTimeIndexStatsPtr stats, bool hide_conditions)
{
    if (!stats)
        return;

    std::lock_guard lock(mutex);
    if (reads.size() >= max_reads)
        return;
    reads.push_back(Read{
        .plan_step = plan_step,
        .database = storage_id.database_name,
        .table = storage_id.table_name,
        .analysis = {},
        .read_time_stats = std::move(stats),
        .with_conditions = with_conditions && !hide_conditions});
}

QueryLogIndexAnalysis QueryLogIndexAnalysisCollector::take()
{
    VectorWithMemoryTracking<Read> taken;
    {
        std::lock_guard lock(mutex);
        taken = std::move(reads);
        reads.clear();
    }

    /// The analysis of a read is registered before the counters of its read, so the stable sort keeps them in order.
    std::ranges::stable_sort(taken, {}, &Read::plan_step);

    QueryLogIndexAnalysis result;
    UInt64 current_plan_step = 0;
    UInt32 position = 0;
    for (auto & read : taken)
    {
        if (read.plan_step != current_plan_step)
        {
            current_plan_step = read.plan_step;
            position = 0;
        }

        auto add = [&](QueryLogIndexAnalysisStage element)
        {
            element.plan_step = read.plan_step;
            element.database = read.database;
            element.table = read.table;
            element.position = ++position;
            result.push_back(std::move(element));
        };

        for (auto & element : read.analysis)
            add(std::move(element));

        if (const auto & stats = read.read_time_stats)
        {
            /// An index that no part reached, as when the read stopped early, has nothing to say.
            for (const auto & stat : stats->skip_indexes)
                if (stat.parts_before.load(std::memory_order_relaxed))
                    add(readTimeElement(Stage::ReadTimeSkip, stat, read.with_conditions));
            if (stats->has_combined && stats->combined.parts_before.load(std::memory_order_relaxed))
                add(readTimeElement(Stage::ReadTimeCombinedSkip, stats->combined, read.with_conditions));
            if (stats->has_runtime_filter && stats->runtime_filter.parts_before.load(std::memory_order_relaxed))
                add(readTimeElement(Stage::RuntimeFilter, stats->runtime_filter, read.with_conditions));
        }
    }

    return result;
}

}

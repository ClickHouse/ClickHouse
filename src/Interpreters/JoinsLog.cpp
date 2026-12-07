#include <Interpreters/JoinsLog.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/SpillingHashJoin.h>
#include <Interpreters/TableJoin.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/PlanStepIndex.h>
#include <Processors/QueryPlan/Profiling/Analysis/JoinStatsAnalyzer.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/Transforms/BuildRuntimeFilterTransform.h>
#include <Processors/Transforms/JoiningTransform.h>
#include <Storages/MergeTree/SealGatedReadTransform.h>
#include <base/getFQDNOrHostName.h>
#include <Common/ClickHouseRevision.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/config_version.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>


namespace DB
{

namespace Setting
{
    extern const SettingsBool log_processors_profiles;
}

namespace
{

DataTypePtr lowCardinalityString()
{
    return std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>());
}

DataTypePtr nullableUInt64()
{
    return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>());
}

Field toField(const std::optional<UInt64> & value)
{
    return value ? Field(*value) : Field();
}

Field toField(const std::optional<Float64> & value)
{
    return value ? Field(*value) : Field();
}

/// Key names are the names of the columns of the join's inputs. A key that an expression computes is
/// named by the expression, with its constants in it, which may be anything the query has, like the
/// literals of `t1.email = 'name@example.com'`. The names do not quote identifiers, so a quote in a
/// column name, like `it's`, cannot be told from the start of a literal: replace everything from the
/// first quote to the last one with `?`. Every string literal lies in between.
String maskLiterals(const String & name)
{
    const size_t first = name.find('\'');
    if (first == String::npos)
        return name;

    const size_t last = name.rfind('\'');
    return name.substr(0, first) + '?' + name.substr(last + 1);
}

UInt64 nanosecondsToMicroseconds(UInt64 ns)
{
    return ns / 1000;
}

UInt64 nonNegative(Int64 value)
{
    return value > 0 ? static_cast<UInt64>(value) : 0;
}

/// Rows the processors of a step pushed to processors of another step, which is what the step outputs.
/// Counting the output of the join transforms alone would miss the joins that run in other processors.
/// The seal that releases the gated reads of the probe side is a signal, not a row of the join result.
UInt64 countStepOutputRows(const VectorWithMemoryTracking<IProcessor *> & step_processors, UInt64 step_index)
{
    UInt64 rows = 0;
    for (auto * processor : step_processors)
    {
        for (auto & output : processor->getOutputs())
        {
            if (!output.isConnected())
                continue;
            const InputPort & next_input = output.getInputPort();
            if (next_input.getProcessor().getQueryPlanStepIndex() != step_index && !SealGatedReadTransform::isSealInput(next_input))
                rows += processor->getPortDataCounters(output).rows;
        }
    }
    return rows;
}

/// The `HashJoin` that holds the build side in memory, under the joins that may switch to another algorithm.
const HashJoin * findInMemoryHashJoin(const IJoin & join)
{
    if (const auto * hash_join = typeid_cast<const HashJoin *>(&join))
        return hash_join;
    if (const auto * spilling = typeid_cast<const SpillingHashJoin *>(&join))
        return spilling->getInMemoryHashJoin();
    if (const auto * switcher = typeid_cast<const JoinSwitcher *>(&join))
        return findInMemoryHashJoin(switcher->getCurrentJoin());
    return nullptr;
}

void fillFromReport(JoinsLogElement & element, const StepAnalysisReport & report)
{
    /// The report of an `IJoin` names the physical sides: `Left` is the probe side and `Right` the build side.
    if (const auto * left = findGroup(report, MetricGroupKey::Left))
    {
        element.probe_rows = findQuantity(*left, MetricKey::Rows);
        element.probe_matched_rows = findQuantity(*left, MetricKey::Matched);
    }
    if (const auto * right = findGroup(report, MetricGroupKey::Right))
    {
        element.build_rows = findQuantity(*right, MetricKey::Rows);
        element.build_matched_rows = findQuantity(*right, MetricKey::Matched);
        /// `partial_merge` reports the build side it wrote to disk with the build side, not in a `Spill` group.
        element.spilled_build_bytes = findQuantity(*right, MetricKey::Spilled);
    }
    if (const auto * hash_table = findGroup(report, MetricGroupKey::HashTable))
    {
        element.hash_table_entries = findQuantity(*hash_table, MetricKey::UniqueKeys);
        element.hash_table_peak_bytes = findQuantity(*hash_table, MetricKey::Memory);
        element.grace_buckets = findQuantity(*hash_table, MetricKey::Buckets);
    }
    if (const auto * spill = findGroup(report, MetricGroupKey::Spill))
    {
        element.spilled_probe_bytes = findQuantity(*spill, MetricKey::LeftSpilled);
        if (const auto spilled_build_bytes = findQuantity(*spill, MetricKey::RightSpilled))
            element.spilled_build_bytes = spilled_build_bytes;
    }
}

}

ColumnsDescription JoinsLogElement::getColumnsDescription()
{
    auto lc_string = lowCardinalityString();

    ColumnsDescription description
    {
        {"hostname", lc_string, "Hostname of the server executing the query."},
        {"clickhouse_version", lc_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", lc_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", std::make_shared<DataTypeDate>(), "The date when the query finished."},
        {"event_time", std::make_shared<DataTypeDateTime>(), "The date and time when the query finished."},
        {"event_time_microseconds", std::make_shared<DataTypeDateTime64>(6), "The date and time with microseconds precision when the query finished."},

        {"query_id", std::make_shared<DataTypeString>(), "ID of the query, as in `system.query_log`."},
        {"initial_query_id", std::make_shared<DataTypeString>(), "ID of the initial query of a distributed query. Each server logs the joins it executed itself."},
        {"normalized_query_hash", std::make_shared<DataTypeUInt64>(), "Hash of the query with literals replaced, as in `system.query_log`. Groups the joins of queries that differ only by their constants."},
        {"plan_step", std::make_shared<DataTypeUInt64>(), "ID of the join step in the query plan, unique within the query. The same as `plan_step` in `system.processors_profile_log`."},
        {"exception_code", std::make_shared<DataTypeInt32>(), "Code of the exception if the query failed, otherwise 0. The statistics of a failed query cover the part of the join that ran."},
    };

    for (const auto & column : getJoinColumnsDescription())
        description.add(column);

    return description;
}

ColumnsDescription JoinsLogElement::getJoinColumnsDescription()
{
    auto lc_string = lowCardinalityString();
    auto array_string = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    auto array_lc_string = std::make_shared<DataTypeArray>(lc_string);
    auto array_uint64 = std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt64>());
    auto array_nullable_uint64 = std::make_shared<DataTypeArray>(nullableUInt64());
    auto array_nullable_float64 = std::make_shared<DataTypeArray>(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>()));
    auto nullable_uint64 = nullableUInt64();

    return ColumnsDescription
    {
        {"algorithm", lc_string, "The join algorithm that executed the join, e.g. `HASH`, `PARALLEL_HASH`, `GRACE_HASH`, `PARTIAL_MERGE`, `FULL_SORTING_MERGE`, `DIRECT`, as in `system.query_log.used_join_algorithms`."},
        {"kind", lc_string, "Kind of the join as it executed: `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `COMMA`, `PASTE`. A swapped join executes the mirrored kind, e.g. `RIGHT` for a `LEFT JOIN` of the query."},
        {"strictness", lc_string, "Strictness of the join as it executed: `ALL`, `ANY`, `RIGHT_ANY`, `SEMI`, `ANTI`, `ASOF`. A hash join whose build keys are all unique executes `ALL` as `RIGHT_ANY`."},
        {"is_filled", std::make_shared<DataTypeUInt8>(), "1 for a join with a table that is already built, as a `Join` table or a dictionary. Its build statistics are those of that table."},
        {"probe_keys", array_string, "Keys of the probe side, one per key of every disjunct. String literals in key expressions are replaced with `?`, and `query_masking_rules` are applied."},
        {"build_keys", array_string, "Keys of the build side, in the same order as `probe_keys` and masked in the same way."},
        {"key_types", array_lc_string, "Types of the probe keys, in the same order as `probe_keys`. Empty for a key that is not a column of the probe side's input."},
        {"disjuncts", std::make_shared<DataTypeUInt32>(), "Number of disjuncts of the `ON` clause, `OR`-ed conditions each with its own keys."},
        {"has_residual_condition", std::make_shared<DataTypeUInt8>(), "1 if the join evaluates a condition other than the key equality for every pair of matching rows."},
        {"hash_table_type", lc_string, "Type of the hash table keys of a hash join, e.g. `key64`, `keys128`, `key_string`, `hashed`. Shows how the key columns were packed. Empty for other algorithms."},

        {"build_rows", nullable_uint64, "Rows of the build side the join stored."},
        {"build_matched_rows", nullable_uint64, "Rows of the build side that matched a probe row. NULL where it is not counted without extra bookkeeping, see the `matches` setting of `EXPLAIN ANALYZE`."},
        {"hash_table_entries", nullable_uint64, "Number of entries in the hash tables of the join: the unique keys of every disjunct. For a `grace_hash` join, of all buckets."},
        {"hash_table_peak_bytes", nullable_uint64, "Peak memory the build side of the join used, the hash tables and the stored rows."},
        {"grace_buckets", nullable_uint64, "Number of buckets of a `grace_hash` join."},
        {"spilled_probe_bytes", nullable_uint64, "Compressed bytes of the probe side written to temporary storage."},
        {"spilled_build_bytes", nullable_uint64, "Compressed bytes of the build side written to temporary storage."},
        {"build_time_us", nullable_uint64, "Time the threads of the query spent building the join, in microseconds, summed over the threads. Zero for an algorithm that reads both sides at once, as `full_sorting_merge`. NULL when `log_processors_profiles` is disabled."},

        {"probe_rows", nullable_uint64, "Rows of the probe side that the join processed."},
        {"probe_matched_rows", nullable_uint64, "Rows of the probe side that matched a build row. NULL where it is not counted without extra bookkeeping."},
        {"output_rows", std::make_shared<DataTypeUInt64>(), "Rows the join step produced."},
        {"matched_output_rows", nullable_uint64, "Rows of `output_rows` that pair a probe row with a build row, without the rows an outer join outputs for the rows that matched nothing, and 0 for an `ANTI` join. NULL where the matched rows are not counted."},
        {"probe_time_us", nullable_uint64, "Time the threads of the query spent probing the join and emitting its result, in microseconds, summed over the threads. NULL when `log_processors_profiles` is disabled."},

        {"estimated_probe_rows", nullable_uint64, "The join order optimizer's estimate of `probe_rows`. NULL without an estimate."},
        {"estimated_build_rows", nullable_uint64, "The join order optimizer's estimate of `build_rows`. NULL without an estimate."},
        {"estimated_output_rows", nullable_uint64, "The join order optimizer's estimate of `output_rows`. NULL without an estimate."},

        {"runtime_filter_names", array_string, "Names of the runtime filters built from the build side, as `EXPLAIN` shows them."},
        {"runtime_filter_build_columns", array_string, "Build side column each runtime filter is built from."},
        {"runtime_filter_probe_columns", array_string, "Probe side column each runtime filter is applied to."},
        {"runtime_filter_kinds", array_lc_string, "Kind of each runtime filter: `ExactSet`, `BloomFilter`, `DenseBitset`, `SingleValue`, `SharedFixedHashMap`, `Disabled`, ... Empty if the filter was not registered on this server."},
        {"runtime_filter_disabled_reasons", array_lc_string, "Why each disabled runtime filter was disabled, otherwise empty."},
        {"runtime_filter_keys", array_nullable_uint64, "Number of keys in each runtime filter, where it is known."},
        {"runtime_filter_bytes", array_nullable_uint64, "Size in bytes of each runtime filter, where it is known."},
        {"runtime_filter_set_bits_ratios", array_nullable_float64, "Share of set bits of each Bloom filter, NULL for other kinds."},
        {"runtime_filter_build_time_us", array_nullable_uint64, "Time the threads of the query spent building each runtime filter, in microseconds. NULL when `log_processors_profiles` is disabled or the filter was built on another server."},
        {"runtime_filter_rows_checked", array_uint64, "Rows each runtime filter checked on this server."},
        {"runtime_filter_rows_passed", array_uint64, "Rows each runtime filter let through on this server."},
        {"runtime_filter_rows_skipped", array_uint64, "Rows each runtime filter let through unchecked, because it was disabled or skipped blocks after passing too many rows."},
        {"runtime_filter_rows_before_ready", array_uint64, "Rows looked up in each runtime filter before it was built, which pass unfiltered."},
        {"runtime_filter_check_time_us", array_uint64, "Time the threads of the query spent checking the rows of `runtime_filter_rows_checked` against each runtime filter on this server, in microseconds. It does not include filtering the columns by the result."},
    };
}

NamesAndAliases JoinsLogElement::getNamesAndAliases()
{
    auto nullable_float64 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>());
    return
    {
        {"probe_hit_rate", nullable_float64, "probe_matched_rows / nullIf(probe_rows, 0)"},
        {"build_hit_rate", nullable_float64, "build_matched_rows / nullIf(build_rows, 0)"},
        {"fanout", nullable_float64, "matched_output_rows / nullIf(probe_matched_rows, 0)"},
    };
}

void JoinsLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i++]->insert(getFQDNOrHostName());
    columns[i++]->insert(VERSION_STRING);
    columns[i++]->insert(SYSTEM_PROCESSOR);
    columns[i++]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    columns[i++]->insert(event_time);
    columns[i++]->insert(event_time_microseconds);

    columns[i++]->insertData(query_id.data(), query_id.size());
    columns[i++]->insertData(initial_query_id.data(), initial_query_id.size());
    columns[i++]->insert(normalized_query_hash);
    columns[i++]->insert(plan_step);
    columns[i++]->insert(exception_code);

    appendJoinColumns(columns, i);
}

void JoinsLogElement::appendJoinColumns(MutableColumns & columns, size_t & i) const
{
    columns[i++]->insert(algorithm);
    columns[i++]->insert(toString(kind));
    columns[i++]->insert(toString(strictness));
    columns[i++]->insert(static_cast<UInt8>(is_filled));

    auto to_array = [](const VectorWithMemoryTracking<String> & values)
    {
        Array array;
        array.reserve(values.size());
        for (const auto & value : values)
            array.emplace_back(value);
        return array;
    };
    columns[i++]->insert(to_array(probe_keys));
    columns[i++]->insert(to_array(build_keys));
    columns[i++]->insert(to_array(key_types));
    columns[i++]->insert(disjuncts);
    columns[i++]->insert(static_cast<UInt8>(has_residual_condition));
    columns[i++]->insert(hash_table_type);

    columns[i++]->insert(toField(build_rows));
    columns[i++]->insert(toField(build_matched_rows));
    columns[i++]->insert(toField(hash_table_entries));
    columns[i++]->insert(toField(hash_table_peak_bytes));
    columns[i++]->insert(toField(grace_buckets));
    columns[i++]->insert(toField(spilled_probe_bytes));
    columns[i++]->insert(toField(spilled_build_bytes));
    columns[i++]->insert(toField(build_time_us));

    columns[i++]->insert(toField(probe_rows));
    columns[i++]->insert(toField(probe_matched_rows));
    columns[i++]->insert(output_rows);
    columns[i++]->insert(toField(matched_output_rows));
    columns[i++]->insert(toField(probe_time_us));

    columns[i++]->insert(toField(estimated_probe_rows));
    columns[i++]->insert(toField(estimated_build_rows));
    columns[i++]->insert(toField(estimated_output_rows));

    auto filters_array = [&](auto && get)
    {
        Array array;
        array.reserve(runtime_filters.size());
        for (const auto & filter : runtime_filters)
            array.emplace_back(get(filter));
        return array;
    };
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.name); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.build_column); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.probe_column); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.kind); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.disabled_reason); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return toField(f.keys); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return toField(f.bytes); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return toField(f.set_bits_ratio); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return toField(f.build_time_us); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.rows_checked); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.rows_passed); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.rows_skipped); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.rows_before_ready); }));
    columns[i++]->insert(filters_array([](const JoinsLogRuntimeFilter & f) { return Field(f.check_time_us); }));
}

DataTypePtr JoinsLogElement::getQueryLogColumnType()
{
    DataTypes types{std::make_shared<DataTypeUInt64>()};
    Names names{"plan_step"};
    for (const auto & column : getJoinColumnsDescription())
    {
        types.push_back(column.type);
        names.push_back(column.name);
    }
    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(types, names));
}

void JoinsLogElement::appendToQueryLogColumn(const JoinsLogElements & elements, IColumn & column)
{
    auto & array = assert_cast<ColumnArray &>(column);
    auto & tuple = assert_cast<ColumnTuple &>(array.getData());

    /// The elements of the tuple are filled in place, as the columns of a block of `system.joins_log` are.
    MutableColumns tuple_columns;
    tuple_columns.reserve(tuple.tupleSize());
    for (size_t k = 0; k < tuple.tupleSize(); ++k)
        tuple_columns.push_back(tuple.getColumnPtr(k)->assumeMutable());

    for (const auto & element : elements)
    {
        size_t i = 0;
        tuple_columns[i++]->insert(element.plan_step);
        element.appendJoinColumns(tuple_columns, i);
    }
    tuple.addSize(elements.size());

    array.getOffsets().push_back(array.getOffsets().back() + elements.size());
}

void JoinsLog::addElements(
    const ContextPtr & query_context,
    const JoinsLogElements & elements,
    UInt64 normalized_query_hash,
    Int32 exception_code,
    std::chrono::system_clock::time_point time)
{
    if (elements.empty())
        return;

    auto joins_log = query_context->getJoinsLog();
    if (!joins_log)
        return;

    const auto event_time = timeInSeconds(time);
    const auto event_time_microseconds = timeInMicroseconds(time);
    const auto query_id = query_context->getCurrentQueryId();
    const auto initial_query_id = query_context->getInitialQueryId();

    for (const auto & element : elements)
    {
        joins_log->add([&](JoinsLogElement & e)
        {
            e = element;
            e.event_time = event_time;
            e.event_time_microseconds = event_time_microseconds;
            e.query_id = query_id;
            e.initial_query_id = initial_query_id;
            e.normalized_query_hash = normalized_query_hash;
            e.exception_code = exception_code;
        });
    }
}

std::shared_ptr<JoinsLogCollector> JoinsLogCollector::getForCurrentQuery()
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return nullptr;

    return query_context->getJoinsLogCollector();
}

void JoinsLogCollector::add(const std::shared_ptr<IJoin> & join, JoinsLogRegistration registration)
{
    std::lock_guard lock(mutex);

    /// A pipeline that is built again and again for one query, as the one of a materialized view for every
    /// inserted block, registers its joins every time. Their joins are gone once the pipeline is, so drop
    /// them before the list grows.
    static constexpr size_t entries_to_check_for_expired = 64;
    if (entries.size() >= entries_to_check_for_expired && entries.size() % entries_to_check_for_expired == 0)
        std::erase_if(entries, [](const Entry & entry) { return entry.join.expired(); });

    /// The joins held by the list never expire. Only the latest builds can be in the query's pipeline.
    static constexpr size_t max_entries = 4096;
    if (entries.size() >= max_entries)
        entries.erase(entries.begin(), entries.begin() + max_entries / 2);

    /// No processor holds the prototype of a sharded join, which only its clones execute, or a Y-shaped
    /// join, from which `MergeJoinTransform` takes only the `TableJoin`. The plan step owns them and is
    /// destroyed before the query ends. They hold no data, so the list keeps them.
    std::shared_ptr<IJoin> held_join = registration.is_sharded || join->pipelineType() == JoinPipelineType::YShaped ? join : nullptr;
    entries.push_back(Entry{join, std::move(held_join), std::move(registration)});
}

/// A shard of a join that may spill to disk switches its algorithm on its own, see `SpillingHashJoin`, while
/// `prototype` is never executed and keeps the algorithm it was planned with. The join is logged with the
/// algorithm a shard switched to, because the spill counters of its row are those of the shards which spilled.
static String shardedJoinAlgorithm(const IJoin & prototype, const String & planned_algorithm, const VectorWithMemoryTracking<IProcessor *> & step_processors)
{
    const String prototype_algorithm = prototype.getAlgorithm();
    for (const auto * processor : step_processors)
    {
        if (const auto * joining = typeid_cast<const JoiningTransform *>(processor))
        {
            String algorithm = joining->getJoin()->getAlgorithm();
            if (algorithm != prototype_algorithm)
                return algorithm;
        }
    }
    return planned_algorithm;
}

JoinsLogElements JoinsLogCollector::collect(const Processors & processors, const ContextPtr & context) const
{
    VectorWithMemoryTracking<Entry> registered;
    {
        std::lock_guard lock(mutex);
        registered = entries;
    }

    JoinsLogElements result;
    if (registered.empty())
        return result;

    UnorderedMapWithMemoryTracking<UInt64, VectorWithMemoryTracking<IProcessor *>> processors_by_step;
    UnorderedMapWithMemoryTracking<String, UInt64> runtime_filter_build_steps;
    for (const auto & processor : processors)
    {
        const UInt64 step_index = processor->getQueryPlanStepIndex();
        if (step_index == PlanStepIndex::NONE)
            continue;

        processors_by_step[step_index].push_back(processor.get());
        if (const auto * build_filter = typeid_cast<const BuildRuntimeFilterTransform *>(processor.get()))
            runtime_filter_build_steps.emplace(build_filter->getFilterKey(), step_index);
    }

    /// The executor measures the time of every processor only when it writes `system.processors_profile_log`,
    /// or when the plan of the query is captured with its statistics.
    const bool processors_are_timed = (context->getSettingsRef()[Setting::log_processors_profiles] && context->getProcessorsProfileLog())
        || context->getPlanLogCapture();

    auto step_elapsed_ns = [&](UInt64 step_index) -> UInt64
    {
        UInt64 ns = 0;
        if (auto it = processors_by_step.find(step_index); it != processors_by_step.end())
            for (const auto * processor : it->second)
                ns += processor->getElapsedNs();
        return ns;
    };

    const auto runtime_filter_lookup = context->getRuntimeFilterLookup();

    /// String literals cover the secret arguments that `system.query_log` hides, like the key of `encrypt`.
    /// `query_masking_rules` are applied as to the `query` column of `system.query_log`.
    const auto masker = SensitiveDataMasker::getInstance();
    auto mask_key = [&](const String & name) -> String
    {
        String masked = maskLiterals(name);
        if (masker)
            masker->wipeSensitiveData(masked);
        return masked;
    };

    /// A step whose pipeline was built more than once registers its join once per build. The last
    /// registration is the one whose processors are in the pipeline.
    UnorderedSetWithMemoryTracking<UInt64> logged_steps;

    for (auto entry_it = registered.rbegin(); entry_it != registered.rend(); ++entry_it)
    {
        const auto & registration = entry_it->registration;

        auto step_it = processors_by_step.find(registration.step_index);
        if (step_it == processors_by_step.end())
            continue;

        auto join = entry_it->join.lock();
        if (!join)
            continue;

        if (!logged_steps.insert(registration.step_index).second)
            continue;

        const auto & step_processors = step_it->second;
        const auto & table_join = join->getTableJoin();

        /// A sharded join is executed by its clones, which hold what is specific to one shard.
        const IJoin * executed_join = join.get();
        for (const auto * processor : step_processors)
        {
            if (const auto * joining = typeid_cast<const JoiningTransform *>(processor))
            {
                executed_join = joining->getJoin().get();
                break;
            }
        }

        JoinsLogElement element;
        element.plan_step = registration.step_index + 1;
        element.algorithm = registration.is_sharded ? shardedJoinAlgorithm(*join, registration.algorithm, step_processors)
                                                    : executed_join->getAlgorithm();
        element.kind = table_join.kind();
        element.strictness = table_join.strictness();
        element.is_filled = registration.is_filled;
        element.estimated_probe_rows = registration.estimated_probe_rows;
        element.estimated_build_rows = registration.estimated_build_rows;
        element.estimated_output_rows = registration.estimated_output_rows;
        element.key_types = registration.key_types;

        const auto & clauses = table_join.getClauses();
        element.disjuncts = static_cast<UInt32>(clauses.size());
        for (const auto & clause : clauses)
        {
            for (const auto & key : clause.key_names_left)
                element.probe_keys.push_back(mask_key(key));
            for (const auto & key : clause.key_names_right)
                element.build_keys.push_back(mask_key(key));
        }
        element.has_residual_condition = table_join.getMixedJoinExpression() != nullptr;

        if (const auto * hash_join = findInMemoryHashJoin(*executed_join))
        {
            element.hash_table_type = hash_join->getKeyTypeName();
            /// A hash join may switch to a cheaper strictness once it sees the build side, see `HashJoin::onBuildPhaseFinish`.
            element.strictness = hash_join->getStrictness();
        }

        /// A join counts nothing unless the query runs with an analyze mode on, see `Context::enableJoinsLog`.
        std::optional<StepAnalysisReport> report;
        if (table_join.collectAnalyzeStats())
        {
            report = JoinStep::buildJoinAnalysisReport(*join, step_processors);
            fillFromReport(element, *report);
        }

        element.output_rows = countStepOutputRows(step_processors, registration.step_index);
        /// An `ANTI` join outputs only the rows that matched nothing. `EXPLAIN ANALYZE` counts its matched
        /// input rows instead, to show the fanout of 1 that excluding a row means, so it is not asked here.
        if (table_join.strictness() == JoinStrictness::Anti)
            element.matched_output_rows = 0;
        /// The report names the physical sides, so the kind is the physical one too.
        else if (report)
            element.matched_output_rows = joinMatchedOutputRows(*report, element.output_rows, table_join.kind(), table_join.strictness());

        if (processors_are_timed)
        {
            UInt64 build_ns = 0;
            UInt64 probe_ns = 0;
            for (const auto * processor : step_processors)
            {
                if (const auto * filling = typeid_cast<const FillingRightJoinSideTransform *>(processor))
                    build_ns += filling->getBuildPhaseFinishNs();

                /// `DelayedJoinedBlocksTransform` loads the buckets of a `grace_hash` join into its hash table.
                if (processor->getQueryPlanStepGroup() == static_cast<size_t>(JoinStep::JoinStage::Build)
                    || typeid_cast<const DelayedJoinedBlocksTransform *>(processor))
                    build_ns += processor->getElapsedNs();
                else
                    probe_ns += processor->getElapsedNs();
            }
            element.build_time_us = nanosecondsToMicroseconds(build_ns);
            element.probe_time_us = nanosecondsToMicroseconds(probe_ns);
        }

        for (const auto & filter_info : table_join.getRuntimeFilters())
        {
            JoinsLogRuntimeFilter & filter = element.runtime_filters.emplace_back();
            filter.name = filter_info.name;
            filter.build_column = mask_key(filter_info.build_column);
            filter.probe_column = mask_key(filter_info.probe_column);

            if (processors_are_timed)
            {
                if (auto build_step_it = runtime_filter_build_steps.find(filter_info.filter_key); build_step_it != runtime_filter_build_steps.end())
                    filter.build_time_us = nanosecondsToMicroseconds(step_elapsed_ns(build_step_it->second));
            }

            const auto runtime_filter = runtime_filter_lookup ? runtime_filter_lookup->find(filter_info.filter_key) : nullptr;
            if (!runtime_filter)
                continue;

            const auto description = runtime_filter->describe();
            filter.kind = toString(description.kind);
            if (description.disabled_reason != RuntimeFilterDisabledReason::None)
                filter.disabled_reason = toString(description.disabled_reason);
            filter.keys = description.keys;
            filter.bytes = description.bytes;
            filter.set_bits_ratio = description.set_bits_ratio;

            const auto & stats = runtime_filter->getStats();
            filter.rows_checked = nonNegative(stats.rows_checked.load(std::memory_order_relaxed));
            filter.rows_passed = nonNegative(stats.rows_passed.load(std::memory_order_relaxed));
            filter.rows_skipped = nonNegative(stats.rows_skipped.load(std::memory_order_relaxed));
            filter.rows_before_ready = nonNegative(stats.rows_before_ready.load(std::memory_order_relaxed));
            filter.check_time_us = nonNegative(stats.check_time_ns.load(std::memory_order_relaxed)) / 1000;
        }

        result.push_back(std::move(element));
    }

    /// Registered in the order the pipeline was built, which is bottom-up through the plan.
    std::ranges::reverse(result);
    return result;
}

}

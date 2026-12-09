#include <Interpreters/AggregationLog.h>

#include <AggregateFunctions/IAggregateFunction.h>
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
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/PlanStepIndex.h>
#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/MergingAggregatedTransform.h>
#include <Processors/Transforms/RadixUniqExactTransform.h>
#include <Processors/Transforms/UniqExactInOrderTransform.h>
#include <QueryPipeline/QueryPipeline.h>
#include <base/getFQDNOrHostName.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/config_version.h>
#include <Common/typeid_cast.h>

#include <string_view>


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

Field toField(const std::optional<UInt64> & value)
{
    return value ? Field(*value) : Field();
}

Array toArray(const VectorWithMemoryTracking<String> & values)
{
    Array array;
    array.reserve(values.size());
    for (const auto & value : values)
        array.emplace_back(value);
    return array;
}

/// The keys of an aggregation are the names of the columns of its input. A key that an expression computes is named by
/// the expression, with the constants in it, which may be anything the query has. The names do not quote identifiers,
/// so a quote in a column name cannot be told from the start of a literal: replace everything from the first quote to
/// the last one with `?`. Every string literal lies in between.
String maskLiterals(const String & name)
{
    const size_t first = name.find('\'');
    if (first == String::npos)
        return name;

    const size_t last = name.rfind('\'');
    return name.substr(0, first) + '?' + name.substr(last + 1);
}

/// The name of the method of a table without the suffix of its two-level form, which `two_level_hash_tables` tells.
String methodName(AggregatedDataVariants::Type type)
{
    std::string_view name = AggregatedDataVariants::getMethodName(type);
    static constexpr std::string_view two_level_suffix = "_two_level";
    if (name.ends_with(two_level_suffix))
        name.remove_suffix(two_level_suffix.size());
    return String(name);
}

/// The processors of one plan step that aggregates, and the aggregators they use.
struct StepAggregation
{
    VectorWithMemoryTracking<IProcessor *> processors;
    /// The parameters of the distinct aggregators, in the order the processors were found.
    VectorWithMemoryTracking<const AggregatingTransformParams *> params;
    UnorderedSetWithMemoryTracking<const Aggregator *> aggregators;
    /// The processors that read the input of the aggregation: the aggregating transforms, one per thread.
    VectorWithMemoryTracking<const IProcessor *> aggregating_processors;
    /// The transforms that merge the buckets of partially aggregated data.
    UInt32 merging_bucket_transforms = 0;
    bool has_aggregating_transform = false;
    bool in_order = false;
    bool merges_partial_results = false;
    const IRadixUniqExactState * radix_state = nullptr;
    /// A `uniqExact` without keys over the input read in order of its argument, which needs no aggregator.
    bool uniq_exact_in_order = false;

    void addParams(const AggregatingTransformParams & transform_params)
    {
        if (aggregators.insert(&transform_params.aggregator).second)
            params.push_back(&transform_params);
    }
};

/// Rows the processors of a step pushed to processors of another step, which is what the step outputs.
UInt64 countStepOutputRows(const VectorWithMemoryTracking<IProcessor *> & step_processors, UInt64 step_index)
{
    UInt64 rows = 0;
    for (auto * processor : step_processors)
    {
        for (auto & output : processor->getOutputs())
        {
            if (!output.isConnected())
                continue;
            const IProcessor & next = output.getInputPort().getProcessor();
            if (next.getQueryPlanStepIndex() != step_index)
                rows += processor->getPortDataCounters(output).rows;
        }
    }
    return rows;
}

/// Rows and bytes the processors of a step received from processors of another step.
IProcessor::PortDataCounters countStepInput(const VectorWithMemoryTracking<IProcessor *> & step_processors, UInt64 step_index)
{
    IProcessor::PortDataCounters counters;
    for (auto * processor : step_processors)
    {
        for (auto & input : processor->getInputs())
        {
            if (!input.isConnected())
                continue;
            const IProcessor & previous = input.getOutputPort().getProcessor();
            if (previous.getQueryPlanStepIndex() != step_index)
            {
                const auto port_counters = processor->getPortDataCounters(input);
                counters.rows += port_counters.rows;
                counters.bytes += port_counters.bytes;
            }
        }
    }
    return counters;
}

}

ColumnsDescription AggregationLogElement::getColumnsDescription()
{
    auto lc_string = lowCardinalityString();
    auto array_string = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    auto array_lc_string = std::make_shared<DataTypeArray>(lc_string);
    auto nullable_uint64 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>());
    auto uint8 = std::make_shared<DataTypeUInt8>();
    auto uint32 = std::make_shared<DataTypeUInt32>();
    auto uint64 = std::make_shared<DataTypeUInt64>();

    return ColumnsDescription
    {
        {"hostname", lc_string, "Hostname of the server executing the query."},
        {"clickhouse_version", lc_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", lc_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", std::make_shared<DataTypeDate>(), "The date when the query finished."},
        {"event_time", std::make_shared<DataTypeDateTime>(), "The date and time when the query finished."},
        {"event_time_microseconds", std::make_shared<DataTypeDateTime64>(6), "The date and time with microseconds precision when the query finished."},

        {"query_id", std::make_shared<DataTypeString>(), "ID of the query, as in `system.query_log`."},
        {"initial_query_id", std::make_shared<DataTypeString>(), "ID of the initial query of a distributed query. Each server logs the aggregations it executed itself."},
        {"is_initial_query", uint8, "1 for the query the client sent, 0 for a query that another server sent as a part of a distributed query, such as the partial aggregation on a shard."},
        {"normalized_query_hash", uint64, "Hash of the query with literals replaced, as in `system.query_log`. Groups the aggregations of queries that differ only by their constants."},
        {"plan_step", uint64, "ID of the aggregation step in the query plan, unique within the query. The same as `plan_step` in `system.processors_profile_log`."},
        {"step", lc_string, "Name of the plan step that executed the aggregation: `Aggregating` for a `GROUP BY` or an aggregation without keys, `MergingAggregated` for merging the partially aggregated results of other servers or replicas."},
        {"exception_code", std::make_shared<DataTypeInt32>(), "Code of the exception if the query failed, otherwise 0. The statistics of a failed query cover the part of the aggregation that ran."},

        {"is_final", uint8, "1 if the aggregation produced the final values of the aggregate functions, 0 if it produced their states for another step or server to merge, as a shard of a distributed query does."},
        {"in_order", uint8, "1 if the aggregation read its input in the order of its keys, see `optimize_aggregation_in_order`, and needed no hash table for it."},
        {"only_merge", uint8, "1 if the aggregation merged states of aggregate functions instead of aggregating rows, as when merging the results of other servers or reading an aggregate projection."},
        {"aggregators", uint32, "Number of aggregators of the step: one per grouping set, two for an aggregate projection read together with parts that do not have it. The columns that describe the keys and the method are those of the first aggregator that built a hash table, the counters are summed over all of them."},
        {"keys", array_string, "Keys of the aggregation. String literals in key expressions are replaced with `?`, and `query_masking_rules` are applied."},
        {"key_types", array_lc_string, "Types of the keys, in the same order as `keys`."},
        {"aggregate_functions", array_lc_string, "Names of the aggregate functions, e.g. `count`, `sum`, `uniqExact`, `sumIf`."},

        {"method", lc_string, "The aggregation method, which is how the keys are packed into the hash tables, e.g. `without_key`, `key8`, `key64`, `keys128`, `key_string`, `serialized`, `nullable_keys256`, `low_cardinality_key_string`, without the `_two_level` suffix of the two-level form. `radix_uniq_exact` for a `uniqExact` without keys computed by buckets. Empty for an aggregation in order or a merge that built no hash table."},
        {"hash_tables", uint32, "Number of hash tables the aggregation built: one per thread that aggregated, and one per merge of the partially aggregated results."},
        {"two_level_hash_tables", uint32, "Number of hash tables that were two-level when their threads finished aggregating, before the conversions to two-level that writing to disk or merging the tables does."},
        {"two_level_conversions", uint32, "Number of hash tables that `group_by_two_level_threshold` or `group_by_two_level_threshold_bytes` converted to two-level while aggregating."},
        {"group_by_two_level_threshold", uint64, "The `group_by_two_level_threshold` that applied to the aggregation. 0 when its tables could not become two-level, as with a single stream and no external aggregation, where nothing would merge the buckets in parallel."},
        {"group_by_two_level_threshold_bytes", uint64, "The `group_by_two_level_threshold_bytes` that applied to the aggregation, 0 in the same cases as `group_by_two_level_threshold`."},
        {"adaptive", uint8, "1 if the adaptive aggregation froze the hash table of some thread and staged rows instead of putting them into it, see `enable_adaptive_aggregator`."},
        {"adaptive_staged_records", uint64, "Records the adaptive aggregation staged instead of putting them into the hash tables, merged into the result by buckets. Their keys are not in `keys_before_merge`."},

        {"threads", uint32, "Number of threads that aggregated the input: the aggregating processors of the step, one per stream of the pipeline."},
        {"input_rows", uint64, "Rows the aggregation read. For a merge, the rows of partially aggregated results, which are their keys."},
        {"input_bytes", uint64, "Uncompressed bytes the aggregation read."},
        {"keys_before_merge", nullable_uint64, "Sum of the keys of the hash tables when their threads finished aggregating, before the tables were merged. Compare with `output_rows` to see how many keys the threads shared. It does not include the keys already written to disk, see `spilled_keys`, or the records the adaptive aggregation staged, see `adaptive_staged_records`. NULL if no hash table was built."},
        {"max_hash_table_keys", nullable_uint64, "The most keys one hash table had when its thread finished aggregating. Compare with `keys_before_merge` divided by `hash_tables` to see how evenly the keys were spread over the threads. NULL if no hash table was built."},
        {"output_rows", uint64, "Rows the step produced: the keys of the result, with the totals of `WITH TOTALS` and the overflow row of `group_by_overflow_mode = 'any'` where the step produces them."},

        {"peak_memory_usage", nullable_uint64, "Peak memory the aggregation state used over all threads: the hash tables, the keys and the aggregate states with what they allocate. NULL when it is not tracked, as for a merge of states that arrive already allocated."},
        {"hash_tables_bytes", nullable_uint64, "Sum of the memory the hash tables used, with their keys and aggregate states, when their threads finished aggregating. NULL if no hash table was built."},
        {"aggregate_state_bytes_per_key", uint64, "Size of the aggregate states of one key, without the memory that the states allocate on their own, as `uniqExact` or `groupArray` do."},

        {"max_bytes_before_external_group_by", uint64, "The memory threshold for writing the aggregation to disk that applied to it, from `max_bytes_before_external_group_by` or `max_bytes_ratio_before_external_group_by`. 0 if the aggregation could not write to disk."},
        {"spilled_parts", uint64, "Number of parts of hash tables written to temporary files, for `radix_uniq_exact` the spills of the buffered keys of its streams. The aggregation was external if it is not 0."},
        {"spilled_keys", uint64, "Keys of the parts of hash tables written to temporary files, for `radix_uniq_exact` the buffered keys, which may repeat."},
        {"spilled_bytes", uint64, "Compressed bytes the aggregation wrote to temporary files, including the rows the adaptive aggregation staged."},

        {"aggregation_time_us", nullable_uint64, "Time the threads of the query spent aggregating the input into the hash tables, in microseconds, summed over the threads. NULL when `log_processors_profiles` is disabled."},
        {"merge_time_us", nullable_uint64, "Time the threads of the query spent merging the hash tables or the partially aggregated results, the parts read from disk included, and converting the result to blocks, in microseconds, summed over the threads. NULL when `log_processors_profiles` is disabled."},
    };
}

NamesAndAliases AggregationLogElement::getNamesAndAliases()
{
    auto nullable_float64 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>());
    return
    {
        {"two_level", std::make_shared<DataTypeUInt8>(), "two_level_hash_tables > 0"},
        {"spilled", std::make_shared<DataTypeUInt8>(), "spilled_parts > 0"},
        {"keys_ratio", nullable_float64, "output_rows / nullIf(input_rows, 0)"},
    };
}

void AggregationLogElement::appendToBlock(MutableColumns & columns) const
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
    columns[i++]->insert(static_cast<UInt8>(is_initial_query));
    columns[i++]->insert(normalized_query_hash);
    columns[i++]->insert(plan_step);
    columns[i++]->insert(step);
    columns[i++]->insert(exception_code);

    columns[i++]->insert(static_cast<UInt8>(is_final));
    columns[i++]->insert(static_cast<UInt8>(in_order));
    columns[i++]->insert(static_cast<UInt8>(only_merge));
    columns[i++]->insert(aggregators);
    columns[i++]->insert(toArray(keys));
    columns[i++]->insert(toArray(key_types));
    columns[i++]->insert(toArray(aggregate_functions));

    columns[i++]->insert(method);
    columns[i++]->insert(hash_tables);
    columns[i++]->insert(two_level_hash_tables);
    columns[i++]->insert(two_level_conversions);
    columns[i++]->insert(group_by_two_level_threshold);
    columns[i++]->insert(group_by_two_level_threshold_bytes);
    columns[i++]->insert(static_cast<UInt8>(adaptive));
    columns[i++]->insert(adaptive_staged_records);

    columns[i++]->insert(threads);
    columns[i++]->insert(input_rows);
    columns[i++]->insert(input_bytes);
    columns[i++]->insert(toField(keys_before_merge));
    columns[i++]->insert(toField(max_hash_table_keys));
    columns[i++]->insert(output_rows);

    columns[i++]->insert(toField(peak_memory_usage));
    columns[i++]->insert(toField(hash_tables_bytes));
    columns[i++]->insert(aggregate_state_bytes_per_key);

    columns[i++]->insert(max_bytes_before_external_group_by);
    columns[i++]->insert(spilled_parts);
    columns[i++]->insert(spilled_keys);
    columns[i++]->insert(spilled_bytes);

    columns[i++]->insert(toField(aggregation_time_us));
    columns[i++]->insert(toField(merge_time_us));
}

AggregationLogElements AggregationLog::collect(const Processors & processors, const ContextPtr & query_context)
{
    /// Ordered by the step index, which is the order the plan was built in, bottom-up.
    MapWithMemoryTracking<UInt64, StepAggregation> steps;
    for (const auto & processor_ptr : processors)
    {
        IProcessor * processor = processor_ptr.get();
        const UInt64 step_index = processor->getQueryPlanStepIndex();
        if (step_index == PlanStepIndex::NONE)
            continue;

        /// Only the steps with processors of an aggregation get a row, but every processor of them counts.
        auto & step = steps[step_index];
        step.processors.push_back(processor);

        if (const auto * aggregating = typeid_cast<const AggregatingTransform *>(processor))
        {
            step.has_aggregating_transform = true;
            step.aggregating_processors.push_back(processor);
            step.addParams(aggregating->getParams());
        }
        else if (const auto * in_order = typeid_cast<const AggregatingInOrderTransform *>(processor))
        {
            step.in_order = true;
            step.aggregating_processors.push_back(processor);
            step.addParams(in_order->getParams());
        }
        else if (const auto * merging = typeid_cast<const MergingAggregatedTransform *>(processor))
        {
            step.merges_partial_results = true;
            step.aggregating_processors.push_back(processor);
            for (const auto * grouping_set_params : merging->getGroupingSetsParams())
                step.addParams(*grouping_set_params);
        }
        else if (const auto * merging_bucket = typeid_cast<const MergingAggregatedBucketTransform *>(processor))
        {
            ++step.merging_bucket_transforms;
            step.addParams(merging_bucket->getParams());
        }
        else if (const auto * radix_route = typeid_cast<const RadixUniqExactRouteTransform *>(processor))
        {
            step.aggregating_processors.push_back(processor);
            step.radix_state = &radix_route->getState();
        }
        else if (typeid_cast<const UniqExactInOrderTransform *>(processor))
        {
            step.in_order = true;
            step.uniq_exact_in_order = true;
            step.aggregating_processors.push_back(processor);
        }
    }

    /// The executor measures the time of every processor only when it writes `system.processors_profile_log`,
    /// or when the plan of the query is captured with its statistics.
    const bool processors_are_timed = (query_context->getSettingsRef()[Setting::log_processors_profiles] && query_context->getProcessorsProfileLog())
        || query_context->getPlanLogCapture();

    /// String literals cover the secret arguments that `system.query_log` hides. `query_masking_rules` are
    /// applied as to the `query` column of `system.query_log`.
    const auto masker = SensitiveDataMasker::getInstance();
    auto mask_key = [&](const String & name) -> String
    {
        String masked = maskLiterals(name);
        if (masker)
            masker->wipeSensitiveData(masked);
        return masked;
    };

    AggregationLogElements result;
    for (const auto & [step_index, step] : steps)
    {
        if (step.params.empty() && !step.radix_state && !step.uniq_exact_in_order)
            continue;

        AggregationLogElement element;
        element.plan_step = step_index + 1;
        element.step = step.processors.front()->getPlanStepName();
        element.in_order = step.in_order;
        element.aggregators = static_cast<UInt32>(step.params.size());

        /// The aggregator that describes the row: the first one that built a hash table, as the one of the parts
        /// without an aggregate projection rather than the one of its parts.
        const AggregatingTransformParams * described = nullptr;
        for (const auto * params : step.params)
        {
            if (params->aggregator.getLogCounters().method.load(std::memory_order_relaxed) != AggregatedDataVariants::Type::EMPTY)
            {
                described = params;
                break;
            }
        }
        if (!described && !step.params.empty())
            described = step.params.front();

        if (described)
        {
            const auto & aggregator = described->aggregator;
            const auto & aggregator_params = aggregator.getParams();
            element.is_final = described->final;
            element.only_merge = aggregator_params.only_merge || step.merges_partial_results;
            for (const auto & key : aggregator_params.keys)
                element.keys.push_back(mask_key(key));
            for (const auto & key_type : aggregator.getKeyTypes())
                element.key_types.push_back(key_type->getName());
            for (const auto & aggregate : aggregator_params.aggregates)
                element.aggregate_functions.push_back(aggregate.function->getName());

            const auto method = aggregator.getLogCounters().method.load(std::memory_order_relaxed);
            if (method != AggregatedDataVariants::Type::EMPTY)
                element.method = methodName(method);
            element.group_by_two_level_threshold = aggregator_params.group_by_two_level_threshold;
            element.group_by_two_level_threshold_bytes = aggregator_params.group_by_two_level_threshold_bytes;
            element.max_bytes_before_external_group_by = aggregator_params.max_bytes_before_external_group_by;
            element.aggregate_state_bytes_per_key = aggregator.getAggregateStatesSize();
        }
        else
        {
            /// A `uniqExact` without keys that is computed by buckets or over the input in order has no aggregator.
            element.is_final = true;
            if (step.radix_state)
                element.method = "radix_uniq_exact";
            element.aggregate_functions.push_back("uniqExact");
        }

        UInt64 hash_tables = 0;
        UInt64 keys_before_merge = 0;
        UInt64 max_hash_table_keys = 0;
        UInt64 hash_tables_bytes = 0;
        UInt64 two_level_hash_tables = 0;
        UInt64 two_level_conversions = 0;
        std::optional<UInt64> peak_memory_usage;
        for (const auto * params : step.params)
        {
            const auto & aggregator = params->aggregator;
            const auto & counters = aggregator.getLogCounters();
            hash_tables += counters.tables.load(std::memory_order_relaxed);
            keys_before_merge += counters.keys_before_merge.load(std::memory_order_relaxed);
            max_hash_table_keys = std::max(max_hash_table_keys, counters.max_table_keys.load(std::memory_order_relaxed));
            hash_tables_bytes += counters.table_bytes.load(std::memory_order_relaxed);
            two_level_hash_tables += counters.two_level_tables.load(std::memory_order_relaxed);
            two_level_conversions += counters.two_level_conversions.load(std::memory_order_relaxed);
            element.spilled_parts += counters.spilled_parts.load(std::memory_order_relaxed);
            element.spilled_keys += counters.spilled_keys.load(std::memory_order_relaxed);
            element.adaptive |= counters.adaptive_engaged.load(std::memory_order_relaxed);
            element.adaptive_staged_records += counters.adaptive_staged_records.load(std::memory_order_relaxed);
            if (const auto * spill_scope = aggregator.getSpillScope())
                element.spilled_bytes += spill_scope->getSpilledBytes();
            if (auto peak = aggregator.getPeakMemoryUsage())
                peak_memory_usage = peak_memory_usage.value_or(0) + *peak;
        }
        if (step.radix_state)
        {
            if (auto peak = step.radix_state->getPeakMemoryUsage())
                peak_memory_usage = peak_memory_usage.value_or(0) + *peak;
            const auto spill = step.radix_state->getSpillStatistics();
            element.max_bytes_before_external_group_by = spill.max_bytes;
            element.spilled_parts += spill.parts;
            element.spilled_keys += spill.keys;
            element.spilled_bytes += spill.bytes;
        }

        element.hash_tables = static_cast<UInt32>(hash_tables);
        element.two_level_hash_tables = static_cast<UInt32>(two_level_hash_tables);
        element.two_level_conversions = static_cast<UInt32>(two_level_conversions);
        /// A table counts even when its thread received no rows, but it has no method then.
        if (element.method.empty() || element.method == "radix_uniq_exact")
            element.hash_tables = 0;
        if (element.hash_tables)
        {
            element.keys_before_merge = keys_before_merge;
            element.max_hash_table_keys = max_hash_table_keys;
            element.hash_tables_bytes = hash_tables_bytes;
        }
        element.peak_memory_usage = peak_memory_usage;

        if (!step.aggregating_processors.empty())
        {
            element.threads = static_cast<UInt32>(step.aggregating_processors.size());
            /// The first input of an aggregating transform reads the input of the aggregation; the others read the
            /// merged result back from the processors the transform added.
            for (const auto * processor : step.aggregating_processors)
            {
                const auto & input = processor->getInputs().front();
                const auto counters = processor->getPortDataCounters(input);
                element.input_rows += counters.rows;
                element.input_bytes += counters.bytes;
            }
        }
        else
        {
            /// A merge of the buckets of partially aggregated results, without a transform that reads them.
            element.threads = step.merging_bucket_transforms;
            const auto counters = countStepInput(step.processors, step_index);
            element.input_rows = counters.rows;
            element.input_bytes = counters.bytes;
        }

        element.output_rows = countStepOutputRows(step.processors, step_index);

        if (processors_are_timed)
        {
            /// Merging the results of other servers is all merge. Otherwise the processors that the aggregating
            /// transforms add when they finish, to merge their tables, are in the group of the final aggregation.
            const bool all_merge = step.merges_partial_results || (!step.has_aggregating_transform && !step.in_order && !step.radix_state);
            UInt64 aggregation_ns = 0;
            UInt64 merge_ns = 0;
            for (const auto * processor : step.processors)
            {
                if (all_merge || processor->getQueryPlanStepGroup() == static_cast<size_t>(AggregatingStep::AggregatingStage::FinalAggregation))
                    merge_ns += processor->getElapsedNs();
                else
                    aggregation_ns += processor->getElapsedNs();
            }
            element.aggregation_time_us = aggregation_ns / 1000;
            element.merge_time_us = merge_ns / 1000;
        }

        result.push_back(std::move(element));
    }

    return result;
}

void AggregationLog::addElements(
    const ContextPtr & query_context,
    const AggregationLogElements & elements,
    UInt64 normalized_query_hash,
    Int32 exception_code,
    std::chrono::system_clock::time_point time)
{
    if (elements.empty())
        return;

    auto aggregation_log = query_context->getAggregationLog();
    if (!aggregation_log)
        return;

    const auto event_time = timeInSeconds(time);
    const auto event_time_microseconds = timeInMicroseconds(time);
    const auto query_id = query_context->getCurrentQueryId();
    const auto & client_info = query_context->getClientInfo();
    const auto initial_query_id = client_info.initial_query_id;
    const bool is_initial_query = client_info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY;

    for (const auto & element : elements)
    {
        aggregation_log->add([&](AggregationLogElement & e)
        {
            e = element;
            e.event_time = event_time;
            e.event_time_microseconds = event_time_microseconds;
            e.query_id = query_id;
            e.initial_query_id = initial_query_id;
            e.is_initial_query = is_initial_query;
            e.normalized_query_hash = normalized_query_hash;
            e.exception_code = exception_code;
        });
    }
}

void AggregationLogCollector::collectPipeline(const QueryPipeline & pipeline, const ContextPtr & context)
{
    auto collector = context->getAggregationLogCollector();
    if (!collector)
        return;

    auto collected = AggregationLog::collect(pipeline.getProcessors(), context);
    if (collected.empty())
        return;

    std::lock_guard lock(collector->mutex);
    for (auto & element : collected)
    {
        if (collector->elements.size() >= max_elements)
            break;
        collector->elements.push_back(std::move(element));
    }
}

AggregationLogElements AggregationLogCollector::take(AggregationLogElements last)
{
    AggregationLogElements result;
    {
        std::lock_guard lock(mutex);
        result = std::move(elements);
        elements.clear();
    }
    result.reserve(result.size() + last.size());
    for (auto & element : last)
        result.push_back(std::move(element));
    return result;
}

}

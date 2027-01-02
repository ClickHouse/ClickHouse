#include <Processors/QueryPlan/AggregationDescription.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/Collator.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Common/Exception.h>
#include <Common/JSONBuilder.h>
#include <Common/iota.h>

#include <algorithm>
#include <fmt/ranges.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_nullable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

void serializeAggregationMethods(const AggregationMethods & methods, WriteBuffer & out)
{
    /// A reader at the gate of this format knows every hash version up to `AggregationHashVersion::Latest` of this
    /// binary. A later hash version needs a gate of its own, and the writer must write a lower version to an older peer.
    writeVarUInt(static_cast<UInt64>(methods.hash_version), out);

    /// Bit layout: 1=enable_packed_string_keys, 2=enable_fixed_and_packed_string_keys.
    UInt8 flags = 0;
    if (methods.enable_packed_string_keys)
        flags |= 1;
    if (methods.enable_fixed_and_packed_string_keys)
        flags |= 2;
    writeIntBinary(flags, out);
}

AggregationMethods deserializeAggregationMethods(ReadBuffer & in)
{
    UInt64 hash_version = 0;
    readVarUInt(hash_version, in);
    if (hash_version > static_cast<UInt64>(AggregationHashVersion::Latest))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The aggregation hash version {} in a serialized query plan is above the latest known version {}",
            hash_version, static_cast<UInt64>(AggregationHashVersion::Latest));

    UInt8 flags = 0;
    readIntBinary(flags, in);
    if (flags & ~UInt8(3))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unknown bits in the aggregation methods of a serialized query plan: {}", static_cast<UInt32>(flags));

    return {
        .hash_version = static_cast<AggregationHashVersion>(hash_version),
        .enable_packed_string_keys = bool(flags & 1),
        .enable_fixed_and_packed_string_keys = bool(flags & 2),
    };
}

AggregationMethods aggregationMethodsFromSettings(const QueryPlanSerializationSettings & settings)
{
    return {
        .hash_version = settings[QueryPlanSerializationSetting::enable_nullable_fixed_and_packed_string_keys_in_aggregation]
            ? AggregationHashVersion::NullableKeysAndPackedString
            : AggregationHashVersion::Initial,
        .enable_packed_string_keys = settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation],
        .enable_fixed_and_packed_string_keys = settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation],
    };
}

AggregationDescription::AggregationDescription(
    SharedHeader input_header_,
    const Names & key_names,
    const AggregateDescriptions & named_aggregates,
    const GroupingSetsParamsList & grouping_sets_,
    const Flags & flags,
    const AggregationMethods & methods_)
    : input_header(std::move(input_header_))
    , final(flags.final)
    , only_merge(flags.only_merge)
    , overflow_row(flags.overflow_row)
    , group_by_use_nulls(flags.group_by_use_nulls)
    , methods(methods_)
{
    grouping_sets.reserve(grouping_sets_.size());
    for (const auto & grouping_set : grouping_sets_)
    {
        auto & used_keys = grouping_sets.emplace_back();
        used_keys.reserve(grouping_set.used_keys.size());
        for (const auto & name : grouping_set.used_keys)
        {
            const auto it = std::ranges::find(key_names, name);
            if (it == key_names.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of a grouping set is not a key of the aggregation", name);
            used_keys.push_back(it - key_names.begin());
        }
    }

    bind(key_names, named_aggregates);
}

void AggregationDescription::bind(const Names & key_names, const AggregateDescriptions & named_aggregates)
{
    PositionalAggregateDescriptions new_aggregates;
    new_aggregates.reserve(named_aggregates.size());
    for (const auto & aggregate : named_aggregates)
        new_aggregates.push_back({
            .function = aggregate.function,
            .parameters = aggregate.parameters,
            .arguments = bindColumnNames(only_merge ? Names{aggregate.column_name} : aggregate.argument_names, *input_header),
            .argument_labels = only_merge ? aggregate.argument_names : Names{},
            .column_name = aggregate.column_name});

    if (only_merge && grouping_sets.empty())
    {
        Names expected_names = key_names;
        for (const auto & aggregate : named_aggregates)
            expected_names.push_back(aggregate.column_name);

        for (size_t i = 0; i < expected_names.size(); ++i)
            if (i >= input_header->columns() || input_header->getByPosition(i).name != expected_names[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The input of an aggregation that merges states must start with the columns {}, got {}",
                    fmt::join(expected_names, ", "), input_header->dumpNames());

        keys.resize(key_names.size());
        iota(keys.data(), keys.size(), size_t(0));
    }
    else
        keys = bindColumnNames(key_names, *input_header);

    aggregates = std::move(new_aggregates);
}

void AggregationDescription::rebind(SharedHeader new_input_header)
{
    if (new_input_header != input_header)
        rebind(std::move(new_input_header), getKeyNames());
}

void AggregationDescription::rebind(SharedHeader new_input_header, const Names & key_names)
{
    const auto named_aggregates = getAggregateDescriptions();
    rebind(std::move(new_input_header), key_names, named_aggregates);
}

void AggregationDescription::rebind(
    SharedHeader new_input_header, const Names & key_names, const AggregateDescriptions & named_aggregates)
{
    input_header = std::move(new_input_header);
    bind(key_names, named_aggregates);
}

void AggregationDescription::rebindToStates(SharedHeader new_input_header)
{
    const auto key_names = getKeyNames();
    const auto named_aggregates = getAggregateDescriptions();
    only_merge = true;
    rebind(std::move(new_input_header), key_names, named_aggregates);
}

PositionalSortDescription AggregationDescription::bindKeyOrder(const SortDescription & sort_description) const
{
    const auto key_names = getKeyNames();

    PositionalSortDescription result;
    result.min_count_to_compile_sort_description = sort_description.min_count_to_compile_sort_description;
    result.compile_sort_description = sort_description.compile_sort_description;
    result.reserve(sort_description.size());
    for (const auto & column : sort_description)
    {
        const auto it = std::ranges::find(key_names, column.column_name);
        if (it == key_names.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} of the sort description is not a key of the aggregation", column.column_name);
        result.emplace_back(column, static_cast<size_t>(it - key_names.begin()));
    }
    return result;
}

SortDescription AggregationDescription::getNamedKeyOrder(const PositionalSortDescription & key_order) const
{
    SortDescription result;
    result.min_count_to_compile_sort_description = key_order.min_count_to_compile_sort_description;
    result.compile_sort_description = key_order.compile_sort_description;
    result.reserve(key_order.size());
    for (const auto & column : key_order)
        result.emplace_back(column, input_header->getByPosition(keys[column.column_number]).name);
    return result;
}

void AggregationDescription::replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, const Names & argument_names)
{
    auto & description = aggregates[aggregate];
    description.function = std::move(function);
    if (only_merge)
        description.argument_labels = argument_names;
    else
        description.arguments = bindColumnNames(argument_names, *input_header);
}

Names AggregationDescription::getKeyNames() const
{
    return getNamesByPositions(keys, *input_header);
}

AggregateDescriptions AggregationDescription::getAggregateDescriptions() const
{
    AggregateDescriptions result;
    result.reserve(aggregates.size());
    for (const auto & aggregate : aggregates)
        result.push_back({
            .function = aggregate.function,
            .parameters = aggregate.parameters,
            .argument_names = only_merge ? aggregate.argument_labels : getNamesByPositions(aggregate.arguments, *input_header),
            .column_name = aggregate.column_name});
    return result;
}

GroupingSetsParamsList AggregationDescription::getGroupingSetsParams() const
{
    const auto key_names = getKeyNames();

    GroupingSetsParamsList result;
    result.reserve(grouping_sets.size());
    for (const auto & used_keys : grouping_sets)
    {
        auto & grouping_set = result.emplace_back();
        for (const size_t key : used_keys)
            grouping_set.used_keys.push_back(key_names[key]);
        for (size_t key = 0; key < key_names.size(); ++key)
            if (!std::ranges::contains(used_keys, key))
                grouping_set.missing_keys.push_back(key_names[key]);
    }
    return result;
}

Block AggregationDescription::getAggregatedHeader(bool finalized) const
{
    Block res;
    for (const size_t key : keys)
        res.insert(input_header->getByPosition(key).cloneEmpty());

    for (const auto & aggregate : aggregates)
    {
        DataTypePtr type;
        if (finalized)
            type = aggregate.function->getResultType();
        else if (only_merge)
            type = input_header->getByPosition(aggregate.arguments[0]).type;
        else
        {
            DataTypes argument_types;
            argument_types.reserve(aggregate.arguments.size());
            for (const size_t argument : aggregate.arguments)
                argument_types.push_back(input_header->getByPosition(argument).type);
            type = make_intrusive<DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters);
        }
        res.insert({type, aggregate.column_name});
    }

    return materializeBlock(res);
}

static Strings topKCollationLocales(const Aggregator::Params::TopKParams & top_k)
{
    Strings locales;
    locales.reserve(top_k.collators.size());
    for (const auto & collator : top_k.collators)
        locales.push_back(collator ? collator->getLocale() : String{});
    return locales;
}

void AggregationDescription::explain(ExplainFormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    auto & out = settings.out;

    out << prefix << "Keys:";
    bool first = true;
    for (const auto & key : getKeyNames())
    {
        out << (first ? " " : ", ");
        first = false;
        out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(key, settings.pretty_names) : key);
    }
    out << '\n';

    if (!aggregates.empty())
    {
        if (settings.pretty)
        {
            out << prefix << "Aggregates:";
            first = true;
            for (const auto & aggregate : getAggregateDescriptions())
            {
                out << (first ? " " : ", ");
                first = false;
                aggregate.explainPretty(settings);
            }
            out << '\n';
        }
        else
        {
            out << prefix << "Aggregates:\n";
            for (const auto & aggregate : getAggregateDescriptions())
                aggregate.explain(out, prefix, 4);
        }
    }

    if (top_k)
    {
        out << fmt::format(
            "{}Top-K: limit={}, columns={}, directions=[{}]", prefix, top_k->k, top_k->key_columns, fmt::join(top_k->directions, ","));
        if (top_k->hasCollators())
            out << fmt::format(", collations=[{}]", fmt::join(topKCollationLocales(*top_k), ","));
        out << '\n';
    }
}

void AggregationDescription::explain(JSONBuilder::JSONMap & map) const
{
    auto keys_array = std::make_unique<JSONBuilder::JSONArray>();

    for (const auto & key : getKeyNames())
        keys_array->add(key);

    map.add("Keys", std::move(keys_array));

    if (!aggregates.empty())
    {
        auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();

        for (const auto & aggregate : getAggregateDescriptions())
        {
            auto aggregate_map = std::make_unique<JSONBuilder::JSONMap>();
            aggregate.explain(*aggregate_map);
            aggregates_array->add(std::move(aggregate_map));
        }

        map.add("Aggregates", std::move(aggregates_array));
    }

    if (top_k)
    {
        auto top_k_map = std::make_unique<JSONBuilder::JSONMap>();
        top_k_map->add("Limit", top_k->k);
        top_k_map->add("Columns", top_k->key_columns);
        auto directions = std::make_unique<JSONBuilder::JSONArray>();
        for (int direction : top_k->directions)
            directions->add(direction);
        top_k_map->add("Directions", std::move(directions));
        if (top_k->hasCollators())
        {
            auto collations = std::make_unique<JSONBuilder::JSONArray>();
            for (const auto & locale : topKCollationLocales(*top_k))
                collations->add(locale);
            top_k_map->add("Collations", std::move(collations));
        }
        map.add("Top-K", std::move(top_k_map));
    }
}

AggregationHints AggregationHints::forAnotherInput() const
{
    AggregationHints result = *this;
    result.skip_merging = false;
    result.limit = 0;
    result.limit_prefix_columns = 0;
    result.uniq_exact_in_order.reset();
    result.order_decided_before_projections = false;
    return result;
}

Aggregator::Params makeAggregatorParams(
    const AggregationDescription & description, const AggregationSettings & settings, const AggregationHints & hints)
{
    BoundAggregates aggregates;
    aggregates.reserve(description.aggregates.size());
    for (const auto & aggregate : description.aggregates)
        aggregates.push_back({.function = aggregate.function, .arguments = aggregate.arguments});

    Aggregator::Params params(
        description.keys,
        std::move(aggregates),
        description.getStatesHeader(),
        description.overflow_row,
        description.only_merge,
        settings,
        description.methods);

    params.top_k = description.top_k;
    if (params.top_k)
        params.top_k->threshold_tracker = hints.top_k_threshold_tracker;

    params.bucket_top_k = hints.bucket_top_k;
    params.threshold_top_k = hints.threshold_top_k;
    params.having_prefilter_op = hints.having_prefilter_op;
    params.having_prefilter_threshold = hints.having_prefilter_threshold;
    params.having_prefilter_count_index = hints.having_prefilter_count_index;
    return params;
}

}

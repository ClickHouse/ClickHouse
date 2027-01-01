#include <Functions/AI/AIUsageEstimator.h>
#include <Functions/IFunctionAdaptors.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Common/checkStackSize.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <ranges>
#include <tuple>

namespace DB
{

namespace
{

/// Switch to sampling when the set reaches this size.
constexpr size_t max_unique_inputs = 1 << 20;

/// The high half of the key decides, because the hash table takes the cell from the low half.
bool isInSample(const UInt128 & key, UInt8 skip_degree)
{
    return (key.items[UInt128::_impl::little(1)] & ((1ULL << skip_degree) - 1)) == 0;
}

UInt64 divideRoundingUp(UInt64 value, UInt64 divisor)
{
    return value / divisor + (value % divisor != 0);
}

}

void AIUsageEstimator::Counter::halveSample()
{
    ++skip_degree;
    /// Once sampled, only distinct misses can be extrapolated. Drop the eviction estimate.
    sent = {};
    decltype(unique_inputs) sample;
    sample.reserve(max_unique_inputs / 2);
    for (const auto & input : unique_inputs)
        if (isInSample(input.getKey(), skip_degree))
        {
            const auto & entry = input.getMapped();
            sample[input.getKey()] = entry;
            if (!entry.cached)
                sent.add(entry.bytes);
        }
    unique_inputs = std::move(sample);
}

void AIUsageEstimator::analyze(const IQueryTreeNode & root, bool short_circuit, const std::function<OutputLength()> & read_history)
{
    size_t ai_calls = 0;
    UnorderedSetWithMemoryTracking<const IFunctionAI *> dependent;
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, NameSet> outputs;
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> derived;

    /// A scalar subquery can already be a constant. Its source expression still carries the calls.
    auto visit = [&](this auto && self, const IQueryTreeNode * node, bool filtered = false) -> bool
    {
        if (!node)
            return false;
        checkStackSize();
        if (auto it = derived.find(node); it != derived.end())
            return it->second;

        bool depends = false;
        if (const auto * query = node->as<QueryNode>())
        {
            bool rows = false;
            for (const auto * part : {query->getJoinTreeNode().get(), query->getPrewhere().get(), query->getWhere().get(),
                                      query->getGroupByNode().get(), query->getHaving().get(), query->getQualify().get()})
                rows |= self(part, rows);
            rows |= self(&query->getOrderBy(), rows) && (query->getLimit() || query->getOffset());

            const auto & projections = query->getProjection().getNodes();
            const auto & columns = query->getProjectionColumns();
            for (size_t i = 0; i < projections.size(); ++i)
                if (self(projections[i].get(), rows) && i < columns.size())
                    outputs[query].insert(columns[i].name);
            depends = rows;
        }
        else if (const auto * union_node = node->as<UnionNode>())
        {
            /// `UNION` matches columns by position, even when the branches use different aliases.
            const auto columns = union_node->computeProjectionColumns();
            for (const auto & branch : union_node->getQueries())
            {
                depends |= self(branch.get());
                const auto * select = branch->as<QueryNode>();
                const auto & names = select ? select->getProjectionColumns() : columns;
                for (size_t i = 0; i < std::min(names.size(), columns.size()); ++i)
                    if (outputs[branch.get()].contains(names[i].name))
                        outputs[node].insert(columns[i].name);
            }
        }
        else if (const auto * constant = node->as<ConstantNode>())
        {
            const auto & source = constant->getSourceExpression();
            depends = self(source.get()) || (source && !outputs[source.get()].empty());
        }
        else if (const auto * column = node->as<ColumnNode>())
        {
            const auto source = column->getColumnSourceOrNull();
            depends = (source && outputs[source.get()].contains(column->getColumnName())) || self(column->getExpression().get(), filtered);
        }
        else
        {
            const auto * function = node->as<FunctionNode>();
            const auto base = function ? function->getFunction() : nullptr;
            const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(base.get());
            const auto * ai = adaptor ? dynamic_cast<const IFunctionAI *>(adaptor->getFunction().get()) : nullptr;
            IFunctionBase::ShortCircuitSettings settings;
            const auto & children = function ? function->getArguments().getNodes() : node->getChildren();
            const bool lazy = short_circuit && base && base->isShortCircuit(settings, children.size());
            bool conditional = false;
            for (size_t i = 0; i < children.size(); ++i)
            {
                const bool input = self(children[i].get(), filtered || conditional);
                depends |= input;
                /// The value in a branch of `if` or `multiIf` cannot control the next branch.
                if (lazy && (i == 0 || settings.arguments_are_commutative || (function->getFunctionName() == "multiIf" && i % 2 == 0)))
                    conditional |= input;
            }
            if (ai)
            {
                if (depends || filtered)
                    dependent.insert(ai);
                ++ai_calls;
                depends = true;
            }
        }
        derived.emplace(node, depends);
        return depends;
    };
    visit(&root);
    {
        std::lock_guard lock(mutex);
        dependent_functions = std::move(dependent);
        /// Only a single generation function can use query-wide token totals.
        if (output.tokens || ai_calls != 1 || counters.size() != 1)
            return;
        const auto & counter = counters.begin()->second;
        if (counter.all.inputs || counter.call.response_bytes)
            return;
    }
    const auto length = read_history();
    std::lock_guard lock(mutex);
    output = length;
}

void AIUsageEstimator::add(const IFunctionAI & function, const FunctionBaseAI::AINamedCollectionConfig & collection,
    SipHash prefix, const Call & call, const Inputs & inputs)
{
    /// Collections can share cached responses but charge different prices.
    const auto name = function.getName();
    prefix.update(name.size());
    prefix.update(name);
    prefix.update(collection.collection_name.size());
    prefix.update(collection.collection_name);
    prefix.update(call.inputs_per_request);
    prefix.update(static_cast<bool>(call.result_cache));

    std::lock_guard lock(mutex);
    auto [it, inserted_call] = counters.try_emplace(prefix.get128());
    auto & counter = it->second;
    if (inserted_call)
    {
        counter.call = call;
        counter.call.input_price = collection.price_per_million_input_tokens;
        counter.call.output_price = collection.price_per_million_output_tokens;
        counter.function = name;
    }
    counter.depends_on_ai_result |= dependent_functions.contains(&function);
    counter.all.inputs += inputs.size();
    counter.all.requests += divideRoundingUp(inputs.size(), call.inputs_per_request);

    const UInt64 previously_sent = counter.sent.inputs;
    const bool warm = call.result_cache && call.result_cache->count();

    for (const auto & item : inputs)
    {
        const auto & key = item.key;
        counter.all.bytes += item.bytes;

        if (!isInSample(key, counter.skip_degree))
            continue;

        decltype(counter.unique_inputs)::LookupResult input = nullptr;
        bool inserted = false;
        counter.unique_inputs.emplace(key, input, inserted);
        if (!inserted)
            continue;

        const size_t weight = warm ? call.result_cache->freshWeight(key) : 0;
        input->getMapped() = {item.bytes, weight != 0};
        if (weight)
        {
            ++counter.cached_inputs;
            counter.cached_weight += weight;
        }
        else if (call.result_cache)
            counter.sent.add(item.bytes);
        if (counter.unique_inputs.size() >= max_unique_inputs)
            counter.halveSample();
    }
    if (!call.result_cache || counter.skip_degree)
        return;

    /// Use the volume of intervening accesses as a proxy for eviction. A wave reads before writing
    /// its results, so repeated keys within the same wave share a request even for oversized replies.
    const UInt64 capacity = call.result_cache->maxSizeInBytes();
    const UInt64 overhead = sizeof(AICallResult) + AICallResultWeight::AI_CALL_RESULT_CACHE_OVERHEAD;
    const UInt64 wave_size = call.wave_size ? call.wave_size : inputs.size();
    UInt64 response_bytes = 0;
    if (call.dimensions)
    {
        /// The provider appends floats one at a time and the cache charges the vector's capacity.
        response_bytes = std::bit_ceil(std::min(call.dimensions, capacity / sizeof(Float32) + 1)) * sizeof(Float32);
    }
    else if (call.wave_size && call.response_bytes)
        response_bytes = *call.response_bytes;
    else if (counter.cached_inputs && (output.from_history || !output.tokens || !call.wave_size))
        response_bytes = counter.cached_weight / counter.cached_inputs - overhead;
    else if (output.tokens && call.wave_size)
    {
        const UInt128 bytes = UInt128{output.tokens} * bytes_per_token / output.calls;
        response_bytes = static_cast<UInt64>(std::min({bytes, UInt128{call.max_output_tokens} * bytes_per_token, UInt128{capacity}}));
    }
    const UInt64 base_weight = overhead + std::min(response_bytes, capacity);

    UInt64 wave_start = counter.cache_clock;
    UInt64 written_before_wave = counter.written_bytes;
    size_t wave_end = wave_size;
    for (const auto & input : inputs)
    {
        if (input.row >= wave_end)
        {
            wave_start = counter.cache_clock;
            written_before_wave = counter.written_bytes;
            wave_end = input.row - input.row % wave_size + wave_size;
        }
        auto & entry = counter.unique_inputs[input.key];
        if (entry.last_seen > wave_start)
            continue;
        const UInt64 weight = base_weight + (call.grows_with_input ? entry.bytes : 0);
        if (!entry.last_seen)
            counter.unique_weight += weight;
        const bool present = entry.last_seen || entry.cached;
        const UInt64 intervening = entry.last_seen ? wave_start - entry.last_seen : written_before_wave;
        const bool evicted = present && counter.unique_weight > capacity && intervening + weight > capacity;
        if (evicted)
            counter.sent.add(entry.bytes);
        if (!present || evicted)
            counter.written_bytes += weight;
        counter.cache_clock += weight;
        entry.last_seen = counter.cache_clock;
    }
    counter.sent.requests += divideRoundingUp(counter.sent.inputs - previously_sent, call.inputs_per_request);
}

VectorWithMemoryTracking<Row> AIUsageEstimator::getEstimates()
{
    std::lock_guard lock(mutex);
    VectorWithMemoryTracking<Row> rows;
    rows.reserve(counters.size());
    const auto length = output;
    struct Usage
    {
        UInt64 input;
        Field completion;
        Field cost;
    };
    auto usage = [&](const Call & call, const Totals & totals) -> Usage
    {
        const UInt64 input = divideRoundingUp(totals.inputs * call.instruction_bytes + totals.bytes, bytes_per_token);
        if (totals.inputs && !call.response_bytes && !length.tokens)
            return {input, {}, {}};
        const UInt128 limit = UInt128{totals.inputs} * call.max_output_tokens;
        UInt128 tokens = (UInt128{totals.inputs} * length.tokens + length.calls / 2) / length.calls;
        if (call.response_bytes)
        {
            const UInt64 bytes = totals.inputs * *call.response_bytes + (call.grows_with_input ? totals.bytes : 0);
            tokens = divideRoundingUp(bytes, bytes_per_token);
        }
        const UInt64 count = static_cast<UInt64>(std::min({tokens, limit, UInt128{std::numeric_limits<UInt64>::max()}}));
        if (!call.input_price || (count && !call.output_price))
            return {input, count, {}};
        const Float64 millionths = static_cast<Float64>(input) * *call.input_price
            + static_cast<Float64>(count) * call.output_price.value_or(0);
        return {input, count, std::round(millionths * 1000) / 1'000'000'000};
    };

    for (const auto & [_, counter] : counters)
    {
        const auto & call = counter.call;
        const auto & all = counter.all;
        const UInt64 rate = 1ULL << counter.skip_degree;
        const UInt64 unique = std::min<UInt64>(counter.unique_inputs.size() * rate, all.inputs);
        auto sent = call.result_cache ? counter.sent : all;
        UInt64 cached = counter.cached_inputs;
        if (call.result_cache && rate > 1)
        {
            sent.inputs = std::min(sent.inputs * rate, unique);
            sent.bytes = std::min(sent.bytes * rate, all.bytes);
            sent.requests = divideRoundingUp(sent.inputs, call.inputs_per_request);
            cached = unique - sent.inputs;
        }

        const auto result = usage(call, sent);
        const bool known_size = call.dimensions || counter.cached_inputs || (call.wave_size && (call.response_bytes || output.tokens));
        const Field evictions = call.result_cache && known_size && rate == 1 ? Field(sent.inputs + cached - unique) : Field();
        rows.push_back({counter.function, call.model, all.inputs, unique, cached, sent.requests, result.input, result.completion, result.cost,
            call.result_cache ? usage(call, all).cost : result.cost, all.requests, rate, static_cast<UInt8>(counter.depends_on_ai_result), evictions});
    }
    std::ranges::sort(rows, {}, [](const Row & row) { return std::tie(row[0], row[1], row[12]); });
    return rows;
}

}

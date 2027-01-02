#include <Functions/AI/AIUsageEstimator.h>
#include <Functions/IFunctionAdaptors.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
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

namespace Setting
{
    extern const SettingsUInt64 ai_function_max_api_calls_per_query;
    extern const SettingsUInt64 ai_function_max_input_tokens_per_query;
    extern const SettingsUInt64 ai_function_max_output_tokens_per_query;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
}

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

void AIUsageEstimator::RequestGroup::halveSample()
{
    ++skip_degree;
    /// Keep the totals for the prefix already scanned. Only future observations use the new weight.
    auto sample = [&](auto & table)
    {
        std::remove_reference_t<decltype(table)> kept;
        kept.reserve(table.size() / 2);
        for (const auto & item : table)
            if (isInSample(item.getKey(), skip_degree))
                kept.insert(item);
        table = std::move(kept);
    };
    sample(entries);
    for (auto & [_, counter] : counters)
        sample(counter.shared_inputs);
}

void AIUsageEstimator::analyze(const IQueryTreeNode & root, const Settings & query_settings, const std::function<OutputLength()> & read_history,
    const IStorage * view)
{
    const bool short_circuit = query_settings[Setting::short_circuit_function_evaluation] != ShortCircuitFunctionEvaluation::DISABLE;
    size_t calls = 0;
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
                                      query->getGroupByNode().get(), query->getHaving().get(), query->getQualify().get(),
                                      query->getLimitByNode().get()})
                rows |= self(part, rows);
            rows |= self(&query->getOrderBy(), rows) && (query->getLimit() || query->getOffset() || query->hasLimitBy());

            const auto & projections = query->getProjection().getNodes();
            const auto & columns = query->getProjectionColumns();
            for (size_t i = 0; i < projections.size(); ++i)
                if (self(projections[i].get(), rows) && i < columns.size())
                    outputs[query].insert(columns[i].name);
            depends = rows || (query->isDistinct() && !outputs[query].empty());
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
            depends |= union_node->getUnionMode() != SelectUnionMode::UNION_ALL && !outputs[node].empty();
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
            /// A non-inlined view is planned separately, before the query that reads it.
            const auto * table = node->as<TableNode>();
            const auto * table_function = node->as<TableFunctionNode>();
            if (table || table_function)
            {
                const auto & storage = table ? table->getStorage() : table_function->getStorage();
                std::lock_guard lock(mutex);
                if (auto it = views.find(storage.get()); it != views.end())
                {
                    outputs[node] = it->second.columns;
                    depends = it->second.rows;
                }
            }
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
                ++calls;
                depends = true;
            }
        }
        derived.emplace(node, depends);
        return depends;
    };
    const bool rows = visit(&root);
    {
        std::lock_guard lock(mutex);
        dependent_functions.merge(dependent);
        ai_calls += calls;
        if (view)
        {
            auto & info = views[view];
            info.rows |= rows;
            info.columns.merge(outputs[&root]);
            return;
        }
        /// Only a single generation function can use query-wide token totals.
        if (!read_history || output.tokens || ai_calls != 1 || groups.size() != 1)
            return;
        const auto & counters = groups.begin()->second.counters;
        if (counters.size() != 1)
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
    /// Group by the provider's cache key first. Only the report distinguishes functions and prices.
    prefix.update(static_cast<bool>(call.result_cache));
    SipHash cache_prefix = prefix;
    const auto cache_key = cache_prefix.get128();
    const auto name = function.getName();
    prefix.update(name.size());
    prefix.update(name);
    prefix.update(collection.collection_name.size());
    prefix.update(collection.collection_name);
    prefix.update(call.inputs_per_request);

    RequestGroup * request_group = nullptr;
    OutputLength length;
    {
        std::lock_guard lock(mutex);
        request_group = &groups[cache_key];
        length = output;
    }

    /// Round each HTTP request separately. Only embeddings can pack multiple inputs into a request.
    auto finishBatch = [&](Totals & totals)
    {
        if (!totals.batch_inputs)
            return;
        ++totals.requests;
        totals.input_tokens += divideRoundingUp(totals.batch_bytes, bytes_per_token);
        totals.batch_bytes = totals.batch_inputs = 0;
    };
    const auto responseTokens = [&](UInt64 bytes)
    {
        return std::min(divideRoundingUp(bytes, bytes_per_token), call.max_output_tokens);
    };
    const UInt64 fixed_tokens = responseTokens(call.response_bytes.value_or(0));
    auto addInput = [&](Totals & totals, UInt64 bytes, UInt64 count)
    {
        totals.inputs += count;
        totals.output_tokens += count * (call.grows_with_input ? responseTokens(*call.response_bytes + bytes) : fixed_tokens);

        const UInt64 size = call.instruction_bytes + bytes;
        if (call.inputs_per_request == 1)
        {
            totals.requests += count;
            totals.input_tokens += count * divideRoundingUp(size, bytes_per_token);
            return;
        }
        while (count)
        {
            const UInt64 take = std::min(count, call.inputs_per_request - totals.batch_inputs);
            totals.batch_inputs += take;
            totals.batch_bytes += take * size;
            count -= take;
            if (totals.batch_inputs == call.inputs_per_request)
                finishBatch(totals);
        }
    };

    /// Uncached totals depend only on this block and can be computed before taking the cache lock.
    Totals all;
    for (const auto & input : inputs)
        addInput(all, input.bytes, 1);
    finishBatch(all);

    auto & group = *request_group;
    std::lock_guard group_lock(group.mutex);
    auto [it, inserted_call] = group.counters.try_emplace(prefix.get128());
    auto & counter = it->second;
    if (inserted_call)
    {
        counter.call = call;
        counter.call.input_price = collection.price_per_million_input_tokens;
        counter.call.output_price = collection.price_per_million_output_tokens;
        counter.function = name;
    }
    counter.functions.insert(&function);

    counter.all.inputs += all.inputs;
    counter.all.requests += all.requests;
    counter.all.input_tokens += all.input_tokens;
    counter.all.output_tokens += all.output_tokens;

    const bool warm = call.result_cache && call.result_cache->count();
    const UInt64 capacity = call.result_cache ? call.result_cache->maxSizeInBytes() : 0;
    const UInt64 overhead = sizeof(AICallResult) + AICallResultWeight::AI_CALL_RESULT_CACHE_OVERHEAD;
    const UInt64 wave_size = call.wave_size ? call.wave_size : inputs.size();
    const bool use_cached_size = !call.dimensions && (!call.wave_size || (!call.response_bytes && (!length.tokens || length.history_samples)));
    UInt64 response_bytes = 0;
    if (call.dimensions)
        response_bytes = std::bit_ceil(std::min(call.dimensions, capacity / sizeof(Float32) + 1)) * sizeof(Float32);
    else if (call.wave_size && call.response_bytes)
        response_bytes = *call.response_bytes;
    else if (group.cached_inputs && use_cached_size)
        response_bytes = group.cached_weight / group.cached_inputs - overhead;
    else if (length.tokens && call.wave_size)
    {
        const UInt128 bytes = UInt128{length.tokens} * bytes_per_token / length.calls;
        response_bytes = static_cast<UInt64>(std::min({bytes, UInt128{call.max_output_tokens} * bytes_per_token, UInt128{capacity}}));
    }
    UInt64 base_weight = overhead + std::min(response_bytes, capacity);
    if (use_cached_size && warm && !group.cached_inputs)
    {
        /// A miss can precede the first cached reply within a block.
        for (const auto & input : inputs)
            if (const auto weight = call.result_cache->freshWeight(input.key))
            {
                base_weight = weight;
                break;
            }
    }

    UInt64 wave_start = group.cache_clock;
    UInt64 written_before_wave = group.written_bytes;
    size_t wave_end = wave_size;
    const UInt64 rate = 1ULL << group.skip_degree;
    /// Overlap random lookups once the table grows beyond the local CPU cache.
    const bool prefetch = group.entries.getBufferSizeInBytes() >= 2 * 1024 * 1024;
    for (size_t i = 0; i < inputs.size(); ++i)
    {
        const auto & input = inputs[i];
        if (prefetch && i + 16 < inputs.size())
            group.entries.prefetch(inputs[i + 16].key);
        if (!isInSample(input.key, group.skip_degree))
            continue;

        decltype(group.entries)::LookupResult pos = nullptr;
        bool inserted = false;
        group.entries.emplace(input.key, pos, inserted);
        auto & entry = pos->getMapped();
        if (inserted)
            entry = {&counter, 0};

        const bool first = inserted || (entry.owner != &counter && counter.shared_inputs.insert(input.key).second);
        if (first)
            counter.unique_inputs += rate;
        if (!call.result_cache)
            continue;

        if (input.row >= wave_end)
        {
            wave_start = group.cache_clock;
            written_before_wave = group.written_bytes;
            wave_end = input.row - input.row % wave_size + wave_size;
        }
        if (entry.last_seen > wave_start)
            continue;

        UInt64 weight = base_weight + (call.grows_with_input ? input.bytes : 0);
        /// Repeated hits still advance the clock if later inputs fill the cache.
        if (!first && group.unique_weight <= capacity)
        {
            group.cache_clock += weight * rate;
            entry.last_seen = group.cache_clock;
            continue;
        }
        const size_t fresh_weight = inserted && warm ? call.result_cache->freshWeight(input.key) : 0;
        if (fresh_weight)
        {
            ++group.cached_inputs;
            group.cached_weight += fresh_weight;
            if (use_cached_size)
                base_weight = weight = group.cached_weight / group.cached_inputs;
        }
        if (inserted)
            group.unique_weight += weight * rate;
        const bool present = entry.last_seen || fresh_weight;
        const UInt64 intervening = entry.last_seen ? wave_start - entry.last_seen : written_before_wave;
        const bool evicted = present && group.unique_weight > capacity && intervening + weight > capacity;
        if (first && present)
            counter.cached_inputs += rate;
        if (evicted)
            counter.evictions += rate;
        if (!present || evicted)
        {
            addInput(counter.sent, input.bytes, rate);
            group.written_bytes += weight * rate;
        }
        group.cache_clock += weight * rate;
        entry.last_seen = group.cache_clock;
    }
    finishBatch(counter.sent);
    while (group.entries.size() >= max_unique_inputs)
        group.halveSample();
}

Block AIUsageEstimator::getSampleBlock()
{
    const auto text = make_intrusive<DataTypeString>();
    const auto count = make_intrusive<DataTypeUInt64>();
    const auto cost = makeNullable(make_intrusive<DataTypeFloat64>());
    const auto flag = make_intrusive<DataTypeUInt8>();
    return Block({
        {text, "function"}, {text, "model"}, {count, "inputs"}, {count, "unique_inputs"},
        {count, "cached_inputs"}, {count, "requests"}, {count, "input_tokens"},
        {makeNullable(count), "output_tokens"}, {cost, "cost"}, {cost, "cost_without_reuse"},
        {count, "requests_without_reuse"}, {count, "sample_rate"},
        {flag, "depends_on_ai_result"}, {makeNullable(count), "estimated_eviction_misses"},
        {cost, "scenario_cost"}, {text, "output_tokens_source"}, {count, "history_samples"},
        {count, "api_call_limit"}, {makeNullable(flag), "would_exceed_quota"}});
}

void AIUsageEstimator::insertEstimates(const Settings & settings, MutableColumns & columns)
{
    std::lock_guard lock(mutex);
    const auto header = getSampleBlock();
    const auto length = output;
    auto insert = [&](const String & name, const Field & value) { columns[header.getPositionByName(name)]->insert(value); };

    struct Estimate
    {
        const Counter * counter;
        UInt64 rate;
        Totals sent;
        bool dependent;
        Field completion;

        [[nodiscard]] bool uncertain() const { return dependent || (counter->call.result_cache && rate > 1); }
    };
    auto completion = [&](const Call & call, const Totals & totals) -> Field
    {
        if (call.response_bytes || !totals.inputs)
            return totals.output_tokens;
        if (!length.tokens)
            return {};
        const UInt128 tokens = (UInt128{totals.inputs} * length.tokens + length.calls / 2) / length.calls;
        return static_cast<UInt64>(std::min({tokens, UInt128{totals.inputs} * call.max_output_tokens, UInt128{std::numeric_limits<UInt64>::max()}}));
    };

    VectorWithMemoryTracking<Estimate> estimates;
    UInt64 requests = 0;
    UInt64 input_tokens = 0;
    UInt64 output_tokens = 0;
    bool unknown_usage = false;
    bool unknown_output = false;
    for (const auto & [_, group] : groups)
    {
        const UInt64 rate = 1ULL << group.skip_degree;
        for (const auto & [key, counter] : group.counters)
        {
            const auto & call = counter.call;
            auto sent = call.result_cache ? counter.sent : counter.all;
            sent.inputs = std::min(sent.inputs, counter.all.inputs);
            sent.requests = std::min(sent.requests, counter.all.requests);
            sent.input_tokens = std::min(sent.input_tokens, counter.all.input_tokens);
            sent.output_tokens = std::min(sent.output_tokens, counter.all.output_tokens);
            bool dependent = false;
            for (const auto * fn : counter.functions)
                dependent |= dependent_functions.contains(fn);
            const auto tokens = completion(call, sent);
            estimates.push_back({&counter, rate, sent, dependent, tokens});
            requests += sent.requests;
            input_tokens += sent.input_tokens;
            if (!tokens.isNull())
                output_tokens += tokens.safeGet<UInt64>();
            unknown_usage |= estimates.back().uncertain();
            unknown_output |= tokens.isNull();
        }
    }

    auto cost = [&](const Call & call, const Totals & totals, const Field & tokens) -> Field
    {
        if (tokens.isNull() || !call.input_price || (tokens.safeGet<UInt64>() && !call.output_price))
            return {};
        const Float64 millionths = static_cast<Float64>(totals.input_tokens) * *call.input_price
            + static_cast<Float64>(tokens.safeGet<UInt64>()) * call.output_price.value_or(0);
        return std::round(millionths * 1000) / 1'000'000'000;
    };

    const UInt64 call_limit = settings[Setting::ai_function_max_api_calls_per_query];
    const UInt64 input_limit = settings[Setting::ai_function_max_input_tokens_per_query];
    const UInt64 output_limit = settings[Setting::ai_function_max_output_tokens_per_query];
    const bool limited = call_limit || input_limit || output_limit;
    const bool exceeds = (call_limit && requests > call_limit) || (input_limit && input_tokens > input_limit)
        || (output_limit && output_tokens > output_limit);
    const bool unknown = limited && (unknown_usage || (output_limit && unknown_output && !exceeds));
    const Field quota = unknown ? Field() : Field(static_cast<UInt8>(exceeds));
    std::ranges::sort(estimates, {}, [](const Estimate & e)
    {
        return std::tie(e.counter->function, e.counter->call.model, e.dependent);
    });
    for (const auto & estimate : estimates)
    {
        const auto & counter = *estimate.counter;
        const auto & call = counter.call;
        const auto & sent = estimate.sent;
        const auto scenario_cost = cost(call, sent, estimate.completion);
        const bool uncertain = estimate.uncertain() || exceeds || unknown;
        const UInt64 unique = std::min(counter.unique_inputs, counter.all.inputs);
        const bool known_size = call.dimensions || counter.cached_inputs || (call.wave_size && (call.response_bytes || output.tokens));

        insert("function", counter.function);
        insert("model", call.model);
        insert("inputs", counter.all.inputs);
        insert("unique_inputs", unique);
        insert("cached_inputs", std::min(counter.cached_inputs, unique));
        insert("requests", sent.requests);
        insert("input_tokens", sent.input_tokens);
        insert("output_tokens", estimate.completion);
        insert("cost", uncertain ? Field() : scenario_cost);
        insert("cost_without_reuse", estimate.dependent ? Field() : cost(call, counter.all, completion(call, counter.all)));
        insert("requests_without_reuse", counter.all.requests);
        insert("sample_rate", estimate.rate);
        insert("depends_on_ai_result", static_cast<UInt8>(estimate.dependent));
        insert("estimated_eviction_misses", call.result_cache && known_size && estimate.rate == 1 ? Field(counter.evictions) : Field());
        insert("scenario_cost", uncertain ? scenario_cost : Field());
        insert("output_tokens_source", String(call.response_bytes ? (call.wave_size ? "response_size" : "embedding")
            : output.history_samples ? "history" : output.tokens ? "override" : "unknown"));
        insert("history_samples", call.response_bytes ? 0 : output.history_samples);
        insert("api_call_limit", call_limit);
        insert("would_exceed_quota", quota);
    }
}

}

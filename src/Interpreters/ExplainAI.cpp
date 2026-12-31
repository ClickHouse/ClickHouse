#include <Interpreters/ExplainAI.h>

#include <Access/Common/SQLSecurityDefs.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/SLRUCachePolicy.h>
#include <Common/quoteString.h>
#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Functions/AI/AICallResultCache.h>
#include <Functions/FunctionBaseAI.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryLog.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/IStorage.h>

#include <functional>
#include <span>
#include <utility>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 ai_function_max_api_calls_per_query;
    extern const SettingsNonZeroUInt64 ai_function_max_concurrent_requests_per_thread;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode result_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The analyzer can evaluate scalar subqueries during planning.
void checkSources(const IAST & node, const ContextPtr & context, bool bounded = false, size_t depth = 0);

void checkTable(const ASTTableExpression & table, const ContextPtr & context, bool bounded, size_t depth)
{
    if (table.table_function)
    {
        const auto & function = table.table_function->as<const ASTFunction &>();
        const auto & name = function.name;
        if (name == "numbers" || name == "numbers_mt")
        {
            if (!bounded && (!function.arguments || function.arguments->children.empty()))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explaining AI functions requires a bounded numbers source");
            return;
        }
        if (name != "values" && name != "file" && name != "generate_series" && name != "generateSeries")
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explaining AI functions requires a local table function");
        return;
    }

    const auto * identifier = table.database_and_table_name ? table.database_and_table_name->as<ASTTableIdentifier>() : nullptr;
    if (!identifier)
        return;

    auto id = identifier->getTableId();
    if (!id.hasDatabase())
        id.database_name = context->getCurrentDatabase();
    const auto storage = DatabaseCatalog::instance().tryGetTable(id, context);
    if (!storage || storage->isMergeTree())
        return;

    const auto name = storage->getName();
    if (name == "SystemNumbers" && !bounded)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explaining AI functions requires a bounded numbers source");
    if (name == "SystemNumbers" || name == "SystemOne" || name == "Memory" || name == "File")
        return;
    if (!storage->isView() || depth >= 32 || !context->getAccess()->isGranted(AccessType::SHOW_COLUMNS, id.database_name, id.table_name))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explaining AI functions requires a supported local source");

    const auto metadata = storage->getInMemoryMetadataPtr(context, false);
    const auto & definition = metadata->getSelectQuery().inner_query;
    if (!definition || (metadata->sql_security_type && metadata->sql_security_type != SQLSecurityType::INVOKER))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explaining AI functions requires a local invoker view");
    checkSources(*definition, context, false, depth + 1);
}

void checkSources(const IAST & node, const ContextPtr & context, bool bounded, size_t depth)
{
    if (const auto * select = node.as<ASTSelectQuery>())
        bounded = static_cast<bool>(select->limitLength());
    if (const auto * table = node.as<ASTTableExpression>())
        checkTable(*table, context, bounded, depth);
    for (const auto & child : node.children)
        checkSources(*child, context, bounded, depth);
}

void checkPlanSources(const QueryPlan::Node & node)
{
    for (const auto * child : node.children)
        checkPlanSources(*child);
    if (!node.children.empty())
        return;
    const auto name = node.step->getName();
    if (name == "ReadFromMergeTree" || name == "ReadFromSystemNumbers" || name == "ReadFromSystemOne"
        || name == "ReadFromFile" || name == "ReadFromMemoryStorage")
        return;
    const auto * read = typeid_cast<const ReadFromStorageStep *>(node.step.get());
    if (!read || !read->getStorage() || read->getStorage()->getName() != "Values")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires a supported local source");
}

const FunctionBaseAI * aiFunction(const ActionsDAG::Node & node)
{
    const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get());
    return adaptor ? dynamic_cast<const FunctionBaseAI *>(adaptor->getFunction().get()) : nullptr;
}

void describe(const QueryPlan::Node & node, WriteBuffer & out)
{
    const ActionsDAG * actions = nullptr;
    if (const auto * expression = typeid_cast<const ExpressionStep *>(node.step.get()))
        actions = &expression->getExpression();
    else if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()))
        actions = &filter->getExpression();

    if (actions)
    {
        for (const auto & action : actions->getNodes())
        {
            if (!action.function_base)
                continue;
            const auto name = action.function_base->getName();
            if (aiFunction(action) || name == "aiEmbed" || name == "aiSimilarity")
                writeString(fmt::format("{} in {}\n", name, node.step->getName()), out);
        }
    }
    for (const auto * child : node.children)
        describe(*child, out);
}

struct History
{
    UInt64 calls = 0;
    UInt64 tokens = 0;
};

struct HistoryLiterals
{
    std::string_view text;
    UInt64 number = 0;
};

/// Pick literals for a cheap check before parsing the logged SQL.
void collectHistoryLiterals(const IAST & node, HistoryLiterals & result)
{
    const auto * function = node.as<ASTFunction>();
    if (function && function->arguments)
    {
        const auto & name = function->name;
        const bool strings = name == "aiGenerate" || name == "map";
        const bool numbers = name == "plus" || name == "equals" || name == "numbers" || name == "numbers_mt";
        for (const auto & arg : function->arguments->children)
        {
            const auto * literal = arg->as<ASTLiteral>();
            if (!literal)
                continue;
            const auto & value = literal->value;
            if (strings && value.getType() == Field::Types::String)
            {
                const auto & text = value.safeGet<String>();
                if (text.size() > result.text.size() && text.find('\'') == String::npos)
                    result.text = text;
            }
            if (numbers && value.getType() == Field::Types::UInt64)
                result.number = std::max(result.number, value.safeGet<UInt64>());
        }
    }
    for (const auto & child : node.children)
        collectHistoryLiterals(*child, result);
}

History readHistory(const ContextPtr & context, const IAST & query)
{
    const auto log = context->getQueryLog();
    if (!log)
        return {};
    const auto & id = log->getTableID();
    if (!context->getAccess()->isGranted(AccessType::SELECT, id.database_name, id.table_name))
        return {};
    const auto table = DatabaseCatalog::instance().tryGetTable(id, context);
    if (!table || !table->isMergeTree())
        return {};

    const auto & client = context->getClientInfo();
    HistoryLiterals literals;
    collectHistoryLiterals(query, literals);
    String prefilter;
    if (literals.number)
    {
        /// Count occurrences inside the prompt separately from the numeric literal.
        const auto digits = toString(literals.number);
        size_t required = 1;
        for (size_t pos = literals.text.find(digits); pos != std::string_view::npos;
             pos = literals.text.find(digits, pos + digits.size()))
            ++required;
        prefilter = fmt::format(R"(
            (use_dictionary OR countSubstrings(query, '{}') >= {}
                OR multiSearchAny(query, ['0x', '0X', '0b', '0_', '1_', '2_', '3_', '4_', '5_', '6_', '7_', '8_', '9_'])))",
            digits, required);
    }
    if (!literals.text.empty())
    {
        if (!prefilter.empty())
            prefilter += " AND ";
        prefilter += fmt::format("arrayExists(s -> sipHash64(s) = {}, splitByChar(char(39), query))", sipHash64(literals.text));
    }
    if (!prefilter.empty())
        prefilter = fmt::format(R"((multiSearchAny(query, ['\\', '$', '‘', 'x\'', 'X\'', 'b\'', 'B\'']) OR ({})) AND )", prefilter);

    /// Use a dictionary only when repeated queries justify copying the SQL.
    const auto sql = fmt::format(R"(
        WITH executions AS
        (
            SELECT query, event_date, event_time, event_time_microseconds, ProfileEvents
            FROM {}
            PREWHERE event_date >= today() - 7 AND type = 'QueryFinish' AND is_initial_query
                AND user = {} AND initial_user = {} AND current_database = {}
                AND query_kind = 'Select' AND has(used_functions, 'aiGenerate')
        ),
        (SELECT uniqExact(fingerprint) * 2 < count() FROM
            (SELECT sipHash64(query) AS fingerprint FROM executions ORDER BY event_date DESC, event_time DESC LIMIT 128)) AS use_dictionary
        SELECT sum(calls), sum(tokens) FROM
        (
            SELECT ProfileEvents['AIAPICalls'] AS calls, ProfileEvents['AIOutputTokens'] AS tokens
            FROM executions
            WHERE {}if(use_dictionary, sipHash64(formatQuerySingleLineOrNull(toLowCardinality(query))),
                                     sipHash64(formatQuerySingleLineOrNull(query))) = {}
                AND calls > 0 AND tokens > 0
                AND ProfileEvents['AIAPICallsRetried'] = 0 AND ProfileEvents['AIAPICallsFailed'] = 0
            ORDER BY event_date DESC, event_time DESC, event_time_microseconds DESC LIMIT 32
        ))", backQuote(id.database_name) + "." + backQuote(id.table_name), quoteString(client.current_user),
        quoteString(client.initial_user), quoteString(context->getCurrentDatabase()), prefilter, sipHash64(query.formatForLogging()));

    ParserSelectWithUnionQuery parser;
    const auto & settings = context->getSettingsRef();
    auto ast = parseQuery(parser, sql, 0, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    InterpreterSelectQueryAnalyzer interpreter(ast, context, SelectQueryOptions().subquery());
    auto io = interpreter.execute();
    PullingPipelineExecutor executor(io.pipeline);
    Chunk chunk;
    if (!executor.pull(chunk) || !chunk.getNumRows())
        return {};
    return {chunk.getColumns()[0]->getUInt(0), chunk.getColumns()[1]->getUInt(0)};
}

/// Rebuild the private SLRU queues only when eviction is possible.
struct CacheSimulation
{
    using Policy = SLRUCachePolicy<UInt128, size_t, UInt128TrivialHash, std::identity>;
    using Snapshot = decltype(std::declval<const AICallResultCache &>().snapshot());
    Policy cache{CurrentMetrics::end(), CurrentMetrics::end(), 0, 0, AICallResultCache::DEFAULT_SIZE_RATIO, nullptr};
    HashMap<UInt128, size_t, UInt128TrivialHash> initial_weights;
    HashSet<UInt128, UInt128TrivialHash> missing_keys;
    UInt64 call_limit = 0;
    size_t streams = 1;
    size_t concurrency = 1;
    bool single = false;
    Snapshot snapshot{};
    size_t available = 0;

    void load(const AICallResultCache & live)
    {
        snapshot = live.snapshot();
        available = snapshot.capacity;
        initial_weights.reserve(snapshot.entries.size());
        for (const auto & entry : snapshot.entries)
        {
            initial_weights[entry.key] = entry.weight;
            available -= entry.weight;
        }
    }

    void restoreQueues()
    {
        if (!snapshot.capacity)
            return;
        cache.setMaxSizeInBytes(snapshot.capacity);
        std::shared_ptr<size_t> weight;
        for (const auto & entry : snapshot.entries)
        {
            if (!weight || *weight != entry.weight)
                weight = std::make_shared<size_t>(entry.weight);
            cache.set(entry.key, weight);
            if (entry.is_protected)
                cache.get(entry.key);
        }
        snapshot = {};
    }
};

struct InputStats
{
    String name;
    FunctionBaseAI::RequestEstimate request;
    UInt64 non_null_rows = 0;
    UInt64 text_bytes = 0;
    UInt64 unique_bytes = 0;
    UInt64 block_distinct = 0;
    UInt64 calls = 0;
    UInt128 input_tokens = 0;
    UInt64 observed_keys = 0;
    size_t observed_weight = 0;
    size_t entry_weight = 0;

    struct Input
    {
        UInt64 last_block = 0;
        UInt64 tokens = 0;
    };
    HashMap<UInt128, Input, UInt128TrivialHash> inputs;
    struct KeyBlock
    {
        size_t rows;
        VectorWithMemoryTracking<std::optional<UInt128>> keys;
    };
    VectorWithMemoryTracking<KeyBlock> blocks;

    UInt64 initialMisses() const { return request.cache ? inputs.size() - observed_keys : non_null_rows; }

    void add(const IColumn & column, UInt64 block_number, UInt64 sample, CacheSimulation & simulation)
    {
        const size_t rows = column.size();
        if (!rows)
            return;
        const size_t repeat = column.isConst() ? rows : 1;
        if (request.cache)
            blocks.push_back({rows, VectorWithMemoryTracking<std::optional<UInt128>>(rows / repeat)});

        String scratch;
        for (size_t i = 0; i < rows / repeat; ++i)
        {
            if (column.isNullAt(i))
                continue;
            const auto text = FunctionBaseAI::sanitizedView(column.getDataAt(i), scratch);
            non_null_rows += repeat;
            text_bytes += text.size() * repeat;
            const auto key = request.cache ? FunctionBaseAI::resultCacheKey(request.prefix, text)
                                           : sipHash128(text.data(), text.size());
            if (request.cache)
                blocks.back().keys[i] = key;
            if (key.items[0] % sample)
                continue;

            auto & input = inputs[key];
            if (!input.last_block)
            {
                unique_bytes += text.size();
                if (sample == 1)
                    input.tokens = request.fixed_tokens + FunctionBaseAI::estimatePromptTokens(text);
                if (const auto * entry = request.cache ? simulation.initial_weights.find(key) : nullptr)
                {
                    observed_weight += entry->getMapped();
                    ++observed_keys;
                }
                else if (request.cache)
                {
                    if (simulation.call_limit && simulation.missing_keys.size() <= simulation.call_limit)
                        simulation.missing_keys.insert(key);
                    if (simulation.snapshot.capacity)
                        input_tokens += input.tokens;
                }
            }
            if (input.last_block != block_number)
            {
                ++block_distinct;
                input.last_block = block_number;
            }
            if (!request.cache)
                input_tokens += UInt128(input.tokens) * repeat;
        }
    }

    /// Concurrent streams can miss the same key before any response arrives.
    void flush(CacheSimulation & simulation, UInt64 response_bytes, bool complete = false)
    {
        if (blocks.empty())
            return;
        if (!response_bytes && name == "aiGenerate" && observed_keys)
            entry_weight = observed_weight / observed_keys;

        if (complete && simulation.single && simulation.snapshot.capacity)
        {
            const auto misses = initialMisses();
            /// Only a complete scan can rule out future reads of the oldest entries.
            if (misses > simulation.available / entry_weight)
            {
                auto & entries = simulation.snapshot.entries;
                auto it = entries.begin();
                while (it != entries.end() && !it->is_protected && !inputs.contains(it->key))
                {
                    simulation.available += it->weight;
                    ++it;
                }
                entries.erase(entries.begin(), it);
            }
            if (misses <= simulation.available / entry_weight)
            {
                calls = misses;
                return;
            }
        }

        if (simulation.snapshot.capacity)
            input_tokens = 0;
        simulation.restoreQueues();
        auto weight = std::make_shared<size_t>(entry_weight);
        for (size_t i = 0; i < blocks.size(); i += simulation.streams)
            replay(simulation, std::span(blocks).subspan(i, std::min(simulation.streams, blocks.size() - i)), weight);
        blocks.clear();
    }

    void replay(CacheSimulation & simulation, std::span<const KeyBlock> group, const std::shared_ptr<size_t> & weight)
    {
        auto & cache = simulation.cache;
        const auto concurrency = simulation.concurrency;
        size_t rows_in_group = 0;
        for (const auto & block : group)
            rows_in_group = std::max(rows_in_group, block.rows);

        /// Repeated hits on a constant key leave the queues unchanged.
        if (group.size() == 1 && group.front().keys.size() == 1 && rows_in_group > concurrency && entry_weight <= cache.maxSizeInBytes())
            rows_in_group = concurrency + 1;

        HashSet<UInt128, UInt128TrivialHash> sent;
        VectorWithMemoryTracking<UInt128> pending;
        for (size_t offset = 0; offset < rows_in_group; offset += concurrency)
        {
            pending.clear();
            for (const auto & block : group)
            {
                sent.clear();
                if (offset >= block.rows)
                    continue;
                const bool constant = block.keys.size() == 1;
                const size_t begin = constant ? 0 : offset;
                const size_t end = constant ? 1 : std::min(block.rows, offset + concurrency);
                for (size_t i = begin; i < end; ++i)
                {
                    if (!block.keys[i])
                        continue;
                    const auto key = *block.keys[i];
                    if (!cache.get(key) && sent.insert(key).second)
                        pending.push_back(key);
                }
            }
            calls += pending.size();
            for (const auto & key : pending)
            {
                input_tokens += inputs.find(key)->getMapped().tokens;
                cache.set(key, weight);
            }
        }
    }
};

void writeCost(const ExplainAISettings & options, const InputStats & stats, UInt64 calls, const History & history, WriteBuffer & out)
{
    writeString(fmt::format(" estimated_input_tokens={}", toString(stats.input_tokens)), out);
    if (calls && !stats.request.max_tokens)
    {
        writeString(" output_token_budget=unknown", out);
        return;
    }
    const auto budget = UInt128(calls) * stats.request.max_tokens;
    writeString(fmt::format(" output_token_budget={}", toString(budget)), out);

    const UInt64 per_call = options.output_tokens ? options.output_tokens : stats.request.output_tokens;
    const bool known = per_call || history.calls || !calls;
    UInt128 output = budget;
    if (history.calls)
    {
        output = (UInt128(calls) * history.tokens + history.calls / 2) / history.calls;
        writeString(fmt::format(" output_source=query_log history_calls={} history_output_tokens={}", history.calls, history.tokens), out);
    }
    else if (known)
        output = UInt128(calls) * per_call;
    output = std::min(budget, output);
    if (known)
        writeString(fmt::format(" estimated_output_tokens={}", toString(output)), out);
    if (options.input_cents_per_million || options.output_cents_per_million)
    {
        const auto cents = static_cast<Float64>(stats.input_tokens) * static_cast<Float64>(options.input_cents_per_million)
            + static_cast<Float64>(output) * static_cast<Float64>(options.output_cents_per_million);
        writeString(fmt::format(" {}={:.10f}", known ? "estimated_cost_usd" : "cost_at_max_output_usd", cents / 1e8), out);
    }
}

/// The number of rows reaching `aiClassify` depends on the result of `aiFilter`.
bool selectFilter(QueryPlan & plan, ActionsDAG::NodeRawConstPtrs & outputs)
{
    auto * child = plan.getRootNode()->children.front();
    const auto * filter = typeid_cast<const FilterStep *>(child->step.get());
    if (!filter)
        return false;
    const auto & dag = filter->getExpression();
    const auto * predicate = dag.findInOutputs(filter->getFilterColumnName()).getWithoutAlias();
    if (!predicate->function_base || predicate->function_base->getName() != "aiFilter")
        return false;

    const auto * classifier = outputs.front();
    if (outputs.size() != 1 || !classifier->function_base || classifier->function_base->getName() != "aiClassify")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires a single aiClassify after aiFilter");
    const auto * input = classifier->children.front();
    if (input->type != ActionsDAG::ActionType::INPUT
        || dag.findInOutputs(input->result_name).getWithoutAlias() != predicate->children.front()->getWithoutAlias())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires the same text for filtering and classification");

    plan.replaceRootNode(child);
    outputs.front() = predicate;
    return true;
}

InputStats prepare(const ActionsDAG::Node & action, const ExplainAISettings & options)
{
    InputStats item;
    const auto * function = aiFunction(action);
    if (!function)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires direct AI projections");
    item.name = function->getName();
    if (item.name != "aiClassify" && item.name != "aiFilter" && item.name != "aiGenerate")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` supports aiClassify, aiFilter and aiGenerate");
    if (options.sample != 1)
        return item;

    ColumnsWithTypeAndName arguments;
    for (const auto * child : action.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    item.request = function->explainRequest(arguments, action.result_type);

    /// Estimate the JSON field, delimiters and stop token in addition to the value.
    constexpr UInt64 json_overhead = 7;
    if (item.name == "aiFilter")
        item.request.output_tokens = json_overhead + 1;
    else if (item.name == "aiClassify")
    {
        const auto labels = (*arguments[1].column)[0].safeGet<Array>();
        UInt64 tokens = 0;
        for (const auto & label : labels)
            tokens += FunctionBaseAI::estimatePromptTokens(label.safeGet<String>());
        if (!labels.empty())
            item.request.output_tokens = json_overhead + (tokens + labels.size() / 2) / labels.size();
    }

    if (item.request.cache)
    {
        UInt64 bytes = options.response_bytes;
        if (!bytes && item.name == "aiGenerate")
            bytes = std::min<UInt64>(item.request.max_tokens, 1 << 30) * 4;
        item.entry_weight = AICallResultWeight::textWeight(std::max<UInt64>(String().capacity(), bytes));
    }
    return item;
}

void writeDistinct(const InputStats & item, UInt64 sample, WriteBuffer & out)
{
    /// Below 100 sampled keys the relative standard error can exceed 10%.
    if (sample > 1 && item.non_null_rows && item.inputs.size() < 100)
    {
        writeString(" unique_inputs_estimate=unknown reason=too_few_sampled_keys\n", out);
        return;
    }
    const auto scale = [sample](UInt64 n, UInt64 maximum) { return std::min(n * sample, maximum); };
    writeString(fmt::format(" unique_inputs_estimate={} block_distinct_estimate={} unique_text_bytes_estimate={}\n",
        scale(item.inputs.size(), item.non_null_rows), scale(item.block_distinct, item.non_null_rows),
        scale(item.unique_bytes, item.text_bytes)), out);
}

}

void ExplainAISettings::validate(const IAST & query, const ContextPtr & context, bool local_text_plan) const
{
    if (response_bytes < 0 || response_bytes > (1LL << 32))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ai_response_bytes must be between 0 and 4294967296");
    if (output_tokens < 0 || input_cents_per_million < 0 || output_cents_per_million < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI token and price settings must be non-negative");
    if ((response_bytes || output_tokens || input_cents_per_million || output_cents_per_million) && (!estimate_calls || sample != 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI response, token and price settings require `estimate_ai_calls = 1` and `ai_sample = 1`");
    if (sample < 1 || sample > 1024 || (sample != 1 && !estimate_calls))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Set `ai_sample` between 1 and 1024. Sampling requires `estimate_ai_calls = 1`");
    if (enabled() && !local_text_plan)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`show_ai_functions` and `estimate_ai_calls` require a local optimized text plan");
    if (enabled())
        checkSources(query, context);
}

void ExplainAISettings::explain(QueryPlan & plan, const IAST & query, const ContextPtr & context, WriteBuffer & out) const
{
    if (!estimate_calls)
    {
        describe(*plan.getRootNode(), out);
        return;
    }

    const auto * root = plan.getRootNode();
    const auto * expression = typeid_cast<const ExpressionStep *>(root->step.get());
    if (!expression || root->children.empty() || plan.staysDistributed())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires a local final projection");
    checkPlanSources(*root);

    /// Count a function once even if it has several aliases.
    ActionsDAG::NodeRawConstPtrs outputs;
    HashSet<const ActionsDAG::Node *> seen;
    for (const auto * output : expression->getExpression().getOutputs())
    {
        const auto * action = output->getWithoutAlias();
        if (seen.insert(action).second)
            outputs.push_back(action);
    }
    if (outputs.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires an AI projection");

    const bool dependent = selectFilter(plan, outputs);
    VectorWithMemoryTracking<InputStats> functions;
    ActionsDAG::NodeRawConstPtrs inputs;
    CacheSimulation simulation;
    size_t cache_bytes = 0;
    for (const auto * action : outputs)
    {
        auto & item = functions.emplace_back(prepare(*action, *this));
        inputs.push_back(action->children.front());
        if (item.request.cache && !cache_bytes)
        {
            simulation.load(*item.request.cache);
            cache_bytes = simulation.snapshot.capacity;
        }
    }

    /// Keep the optimized input plan, including `LIMIT`, joins and filters.
    auto projection = ActionsDAG::cloneSubDAG(inputs, false);
    if (projection.hasStatefulFunctions())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` cannot evaluate a stateful input");
    auto * target = plan.getRootNode();
    const auto & header = target->children.front()->step->getOutputHeader();
    target->step = std::make_unique<ExpressionStep>(header, std::move(projection));
    auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context), false);
    const size_t streams = std::max<size_t>(1, std::min(builder->getNumThreads(), builder->getNumStreams()));
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    for (const auto & processor : pipeline.getProcessors())
        if (dynamic_cast<const RemoteSource *>(processor.get()) || dynamic_cast<const DelayedSource *>(processor.get()))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`estimate_ai_calls` requires local sources");

    const auto & settings = context->getSettingsRef();
    if (settings[Setting::result_overflow_mode] != OverflowMode::THROW
        || settings[Setting::read_overflow_mode] != OverflowMode::THROW
        || settings[Setting::timeout_overflow_mode] != OverflowMode::THROW)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`estimate_ai_calls` requires throwing overflow modes");

    const auto quota = context->getQuota();
    pipeline.setLimitsAndQuota(StreamLocalLimits::forQueryResult(settings), quota);
    if (quota)
        pipeline.setQuota(quota);

    /// Count shared misses once, stopping as soon as they exceed the call limit.
    const bool multiple = functions.size() > 1;
    const UInt64 limit = settings[Setting::ai_function_max_api_calls_per_query];
    simulation.call_limit = multiple ? limit : 0;
    simulation.concurrency = settings[Setting::ai_function_max_concurrent_requests_per_thread];
    simulation.streams = streams;
    simulation.single = !multiple && streams == 1;
    PullingPipelineExecutor executor(pipeline);
    Chunk chunk;
    UInt64 block = 0;
    UInt64 rows = 0;
    while (executor.pull(chunk))
    {
        ++block;
        rows += chunk.getNumRows();
        for (size_t i = 0; i < functions.size(); ++i)
        {
            auto & item = functions[i];
            /// A warm block can change the estimated response weight for the next block.
            if (simulation.single && block == 2 && item.initialMisses() && !simulation.initial_weights.empty())
                item.flush(simulation, response_bytes);
            item.add(*chunk.getColumns()[i], block, sample, simulation);
            /// Keep up to four blocks for a scan of distinct keys that fit, or of cache hits.
            if (simulation.single && simulation.snapshot.capacity && block <= 4)
            {
                const auto misses = item.initialMisses();
                if (block == 1 || !misses || (misses == item.non_null_rows && misses <= simulation.available / item.entry_weight / 4))
                    continue;
            }
            if (item.blocks.size() >= streams)
                item.flush(simulation, response_bytes);
        }
    }
    UInt64 required_calls = simulation.missing_keys.size();
    UInt64 total = 0;
    UInt64 forecast = 0;
    for (auto & item : functions)
    {
        item.flush(simulation, response_bytes, true);
        if (!item.request.cache || !multiple)
            required_calls += item.initialMisses();
        total += item.non_null_rows;
        writeString(fmt::format("{} rows={} calls_without_cache={} text_bytes={} sample=1/{} sampled_keys={}",
            item.name, rows, item.non_null_rows, item.text_bytes, sample, item.inputs.size()), out);
        if (sample == 1)
        {
            const auto calls = item.request.cache ? item.calls : item.non_null_rows;
            forecast += calls;
            const auto misses = item.initialMisses();
            /// Another projection can populate the same entry before this one.
            const auto min_calls = item.request.cache && multiple ? 0 : misses;
            const auto max_calls = misses || multiple ? item.non_null_rows : 0;
            writeString(fmt::format(" estimated_calls={} cache_bytes={} streams={} assumed_entry_bytes={} initial_misses={} calls_range={}..{}",
                calls, item.request.cache ? cache_bytes : 0, streams, item.entry_weight, misses, min_calls, max_calls), out);

            History history;
            if (calls && !multiple && item.name == "aiGenerate" && !output_tokens)
                history = readHistory(context->getQueryContext(), query);
            writeCost(*this, item, calls, history, out);
            if (!response_bytes && item.name == "aiGenerate" && item.observed_keys)
                writeString(fmt::format(" observed_keys={}", item.observed_keys), out);
        }
        writeDistinct(item, sample, out);
    }

    if (dependent)
        writeString(fmt::format("aiClassify calls_without_cache=0..{} depends_on=aiFilter\n", total), out);
    if (!limit)
        return;

    const UInt64 upper = dependent ? total * 2 : total;
    const char * status = total > limit ? "no" : (upper <= limit ? "yes" : "depends");
    const String range = dependent ? fmt::format("{}..{}", total, upper) : toString(total);
    writeString(fmt::format("total_calls_without_cache={} call_limit={} fits_without_cache={}", range, limit, status), out);
    if (sample == 1 && !dependent)
    {
        const char * verdict = required_calls > limit ? "over" : (total <= limit || !required_calls ? "within" : "uncertain");
        writeString(fmt::format(" forecast_calls={} budget_no_retries={}", forecast, verdict), out);
    }
    writeString("\n", out);
}

}

#include <Interpreters/QueryOracleChecker.h>

#include <Access/EnabledRowPolicies.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Common/ProfileEvents.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/QueryOracles/OracleSettings.h>
#include <Interpreters/QueryOracles/OracleRegistry.h>
#include <Interpreters/QueryOracles/OracleExec.h>
#include <Interpreters/QueryOracles/OracleCompare.h>
#include <Interpreters/QueryOracles/OracleGate.h>
#include <Interpreters/QueryOracles/OracleFixture.h>
#include <Interpreters/QueryOracles/OracleRunner.h>
#include <fmt/format.h>
#include <Interpreters/GetAggregatesVisitor.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTWithAlias.h>
#include <Common/FieldVisitorToString.h>
#include <Interpreters/ApplyWithGlobalVisitor.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/IndicesDescription.h>
#include <Interpreters/ExpressionActions.h>
#include <functional>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageLog.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageStripeLog.h>
#include <Common/assert_cast.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Core/Joins.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadBufferFromString.h>
#include <Common/QueryFuzzer.h>
#include <Common/quoteString.h>
#include <Common/thread_local_rng.h>
#include <Poco/String.h>

#include <algorithm>
#include <array>
#include <unordered_set>


namespace ProfileEvents
{
extern const Event ASTFuzzerOracleChecks;
extern const Event ASTFuzzerOracleMismatches;
}

namespace DB
{

namespace Setting
{
extern const SettingsBool ast_fuzzer_oracle;
extern const SettingsString ast_fuzzer_oracles;
extern const SettingsBool enable_global_with_statement;
extern const SettingsBool final;
extern const SettingsJoinStrictness join_default_strictness;
extern const SettingsBool make_distributed_plan;
extern const SettingsBool query_plan_enable_optimizations;
extern const SettingsUInt64 max_expanded_ast_elements;
extern const SettingsUInt64 max_parser_backtracks;
extern const SettingsUInt64 max_parser_depth;
extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int AST_FUZZER_ORACLE_MISMATCH;
extern const int ATTEMPT_TO_READ_AFTER_EOF;
extern const int CANNOT_COMPRESS;
extern const int CANNOT_DECOMPRESS;
extern const int CANNOT_READ_ALL_DATA;
extern const int CHECKSUM_DOESNT_MATCH;
extern const int CORRUPTED_DATA;
extern const int LOGICAL_ERROR;
extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}


namespace
{

/// Backstop list of function names that invalidate oracle checks. Most regular
/// functions are picked up dynamically via `FunctionFactory::tryGet`'s
/// `isDeterministic` (no list maintenance needed there). This set covers what
/// `FunctionFactory` does not reach: table functions (registered in
/// `TableFunctionFactory`), and aggregate functions not registered as
/// `is_order_dependent` whose metamorphic `State`/`Merge` rewrite legitimately
/// produces a different value than direct evaluation (so they aren't
/// "non-deterministic functions" in the `system.functions` sense, but they are
/// unsafe for oracle equality).
const std::unordered_set<String> & nonDeterministicFunctions()
{
    static const std::unordered_set<String> non_deterministic_functions = {
        "rand", "rand32", "rand64", "randConstant", "randUniform", "randNormal",
        "randBernoulli", "randExponential", "randChiSquared", "randStudentT",
        "randFisherF", "randLogNormal", "randPoisson",
        "generateUUIDv4", "generateUUIDv7", "generateSnowflakeID",
        "now", "now64", "today", "yesterday",
        "rowNumberInBlock", "blockNumber", "blockSize",
        "runningDifference", "runningDifferenceStartingWithFirstValue",
        /// `neighbor` and `runningAccumulate` read across rows in physical block
        /// order (offset neighbours / a running state), so any rewrite that reorders,
        /// repartitions or reblocks the input (TLP partitions, NoREC, DQP setting
        /// toggles, multi-thread reads) changes their per-row output legitimately.
        "neighbor", "runningAccumulate",
        "currentDatabase", "queryID", "serverUUID",
        "getSetting", "fuzzBits", "throwIf",
        /// `indexHint` filters at granule granularity: the rows that survive it
        /// depend on index layout, not on the predicate value, so any rewrite
        /// that moves or negates it (TLP partitions, NoREC `countIf`) changes
        /// the result legitimately.
        "indexHint",
        /// These report whether a `JSON` path or a `Dynamic` value has its own subcolumn or sits in shared data,
        /// which depends on the column holding the value (a join or a merge can change it), not on the value.
        /// `byteSize` measures that representation, so it depends on it too.
        "JSONDynamicPaths", "JSONDynamicPathsWithTypes", "JSONSharedDataPaths", "JSONSharedDataPathsWithTypes",
        "isDynamicElementInSharedData", "byteSize",
        /// `viewExplain` (the table function behind `SELECT ... FROM (EXPLAIN ...)`)
        /// returns the query plan as rows. The plan text legitimately changes when
        /// DQP toggles an optimizer setting, so comparing such results is comparing
        /// plans, not data.
        "viewExplain",
        "file", "url", "s3", "hdfs", "input",
        "numbers", "numbers_mt", "zeros", "zeros_mt", "generateRandom",
        "generate_series", "generateSeries",
        "randomPrintableASCII", "randomString", "randomFixedString",
        "fuzzQuery",
        "materialize",
        /// Non-deterministic or approximate aggregate functions.
        "anyRespectNulls", "anyLastRespectNulls",
        /// `anyRespectNulls` / `anyLastRespectNulls` are aliases; these are the
        /// names they are registered under and are equally valid in a query.
        "any_respect_nulls", "anyLast_respect_nulls",
        "groupArray_respect_nulls",
        "uniqHLL12", "uniqCombined", "uniqCombined64", "uniqTheta",
        /// Approximate quantile/median functions: State/Merge gives different results
        /// than direct computation due to approximate merging algorithms. Block both
        /// the singular and plural-result variants (the fuzzer dictionary contains
        /// `quantiles*` as well, and they share the same approximate merge logic).
        "median", "quantile", "quantiles",
        "quantileTDigest", "quantileTDigestWeighted",
        "quantilesTDigest", "quantilesTDigestWeighted",
        "quantileGK", "quantilesGK",
        "quantileBFloat16", "quantileBFloat16Weighted",
        "quantilesBFloat16", "quantilesBFloat16Weighted",
        "quantileDD", "quantilesDD",
        "quantileTiming", "quantileTimingWeighted",
        "quantilesTiming", "quantilesTimingWeighted",
        "quantileDeterministic", "quantilesDeterministic",
        "quantileExact", "quantileExactWeighted",
        "quantilesExact", "quantilesExactWeighted",
        "quantileExactLow", "quantileExactHigh",
        "quantilesExactLow", "quantilesExactHigh",
        "quantileExactExclusive", "quantileExactInclusive",
        "quantilesExactExclusive", "quantilesExactInclusive",
        "quantileInterpolatedWeighted", "quantilesInterpolatedWeighted",
        /// `quantilePrometheusHistogram` accumulates the cumulative bucket value per
        /// bucket bound, and that value may be a `Float64` — so the per-bucket sums
        /// are order-dependent, unlike the `UInt64`-weighted
        /// `quantileExactWeightedInterpolated`, which stays exact and is therefore
        /// deliberately NOT listed here.
        "quantilePrometheusHistogram", "quantilesPrometheusHistogram",
        /// Floating-point aggregates whose State/Merge path can differ from direct
        /// computation. `sum` / `sumWithOverflow` are
        /// blocked because floating-point addition is non-associative — the
        /// metamorphic `sumState`/`sumMerge` rewrite can legitimately produce a
        /// different rounded value than direct `sum` over Float32/Float64
        /// arguments. We don't try to inspect argument types here, so we exclude
        /// `sum` family unconditionally — that costs some integer-sum coverage
        /// but eliminates a flaky-mismatch source.
        "stddevPop", "stddevSamp", "stddevPopStable", "stddevSampStable",
        "varPop", "varSamp", "varPopStable", "varSampStable",
        "covarPop", "covarSamp", "covarPopStable", "covarSampStable", "corr", "corrStable",
        "corrMatrix", "covarPopMatrix", "covarSampMatrix",
        "avg", "avgWeighted",
        "skewPop", "skewSamp", "kurtPop", "kurtSamp",
        "sum", "sumWithOverflow", "sumKahan", "sumCount",
        /// Per-key sums over maps and arrays add the same floating-point values in
        /// a merge-order-dependent order, exactly like `sum` above.
        "sumMappedArrays", "sumMapWithOverflow",
        "sumMapFiltered", "sumMapFilteredWithOverflow",
        "initializeAggregation",
        /// Order-dependent aggregate functions.
        "groupArraySorted",
        /// Events with equal timestamps are matched in arrival order.
        "sequenceMatch", "sequenceCount", "sequenceMatchEvents", "sequenceNextNode",
        /// Approximate/formatting-dependent aggregates.
        "entropy", "exponentialMovingAverage", "exponentialTimeDecayedAvg",
        "simpleLinearRegression", "sparkBar", "histogram",
        "retentionState",
        /// `largestTriangleThreeBuckets` (LTTB) downsamples to a fixed number of
        /// points; the selection depends on input row order, and with the `Distinct`
        /// combinator the deduplicated set feeds LTTB in a parallel-merge-dependent
        /// order, so the result varies run-to-run even at a fixed setting. Any
        /// plan-changing rewrite (DQP setting toggle, State/Merge, subquery wrap)
        /// then legitimately differs from direct evaluation.
        "largestTriangleThreeBuckets",
        /// `boundingRatio` divides by the gap between the leftmost and rightmost
        /// points: on ties in the x argument which point wins is merge-order
        /// dependent, and the ratio is a Float64 either way.
        "boundingRatio",
        /// Depends on physical data layout, not values.
        "estimateCompressionRatio",
        /// Statistical hypothesis-test / correlation aggregates: they return
        /// floating-point statistics or p-values computed with rank/tie handling
        /// and non-associative summation, so the State/Merge, DQP and
        /// subquery-rewrite paths legitimately differ from direct evaluation.
        "mannWhitneyUTest", "studentTTest", "studentTTestOneSample", "welchTTest", "meanZTest",
        "analysisOfVariance",
        "kolmogorovSmirnovTest", "rankCorr", "theilsU", "cramersV",
        "cramersVBiasCorrected", "contingency", "categoricalInformationValue",
    };
    return non_deterministic_functions;
}

/// Maximum formatted query length for oracle sub-queries.
constexpr size_t MAX_ORACLE_QUERY_LENGTH = 10000;

/// `MAX_ORACLE_OUTPUT_SIZE` and `MAX_ORACLE_RESULT_ROWS` live in QueryOracles/OracleSettings.h
/// (shared with `oraclePinnedSettings`, which pins the matching result caps).

/// Case-insensitive view of `nonDeterministicFunctions`. ClickHouse resolves
/// aggregate (and scalar) function names case-insensitively and the parser
/// preserves whatever spelling the fuzzer produced, so a query using `SUM` or
/// `AVG` must still match the unsafe set. Compare lowercased.
const std::unordered_set<String> & nonDeterministicFunctionsLower()
{
    static const std::unordered_set<String> non_deterministic_functions_lower = []
    {
        std::unordered_set<String> result;
        result.reserve(nonDeterministicFunctions().size());
        for (const auto & name : nonDeterministicFunctions())
            result.insert(Poco::toLower(name));
        return result;
    }();
    return non_deterministic_functions_lower;
}

/// Strip the LONGEST matching combinator suffix from `name`, returning false
/// when nothing matched. Longest-match (rather than first-in-list) is what
/// keeps overlapping combinators correct regardless of list order: e.g.
/// `*SimpleState` must lose `SimpleState`, not `State` (which would strand a
/// `Simple`), and `*RespectNulls` must lose `RespectNulls`, not `Null`.
bool stripLongestCombinatorSuffix(String & name)
{
    const String * best = nullptr;
    for (const auto & suffix : aggregateCombinatorSuffixes())
        if (name.size() > suffix.size() && name.ends_with(suffix)
            && (!best || suffix.size() > best->size()))
            best = &suffix;
    if (!best)
        return false;
    name.resize(name.size() - best->size());
    return true;
}

/// Strip aggregate-function combinator suffixes from the right of `name`
/// repeatedly, so e.g. `first_valueOrNullDistinct` becomes `first_value`.
/// Cheap and safe: we never strip into an empty string and stop as soon as no
/// suffix matches.
String stripAggregateCombinators(String name)
{
    while (stripLongestCombinatorSuffix(name)) {}
    return name;
}

/// Resolve an aggregate function alias to the name it was registered under.
/// ClickHouse aliases plenty of aggregates whose `State`/`Merge` rewrite is
/// unsafe for the oracle — `min_by`/`max_by` for `argMin`/`argMax`, `array_agg`
/// for `groupArray`, `lttb` for `largestTriangleThreeBuckets`, every `median*`
/// for the matching `quantile*`, `approx_top_count` for `approx_top_k`, `anova`
/// for `analysisOfVariance`, `STDDEV_POP`/`VAR_SAMP`/`COVAR_POP` for the
/// `stddev*`/`var*`/`covar*` families — and listing each alias by hand is the
/// kind of bookkeeping that rots silently: one missing spelling is one false
/// oracle mismatch reddening master CI. Resolve through the factory instead:
/// `getAliasToOrName` consults both alias maps, so a case-insensitive alias
/// resolves through any spelling of it (`StdDev_Pop` as much as `STDDEV_POP`),
/// and a name that is not an alias comes back unchanged. Over-matching a
/// spelling ClickHouse would not resolve at all only skips one more query,
/// which is safe.
String resolveAggregateAlias(const String & name)
{
    return AggregateFunctionFactory::instance().getAliasToOrName(name);
}

/// True if `name`, after removing zero or more combinator suffixes, names an
/// entry of `nonDeterministicFunctions` (matched case-insensitively).
/// Membership must be tested at EVERY stripping stage, not only at the
/// fixpoint: real aggregate names can themselves end in a combinator-looking
/// word, e.g. `retentionStateOrNull` strips to `retentionState` (a set
/// member), but one more iteration eats the literal `State` and produces
/// `retention`, which the set does not contain.
bool namesUnsafeFunctionAfterStripping(String name)
{
    while (true)
    {
        if (nonDeterministicFunctionsLower().contains(Poco::toLower(name)))
            return true;
        if (!stripLongestCombinatorSuffix(name))
            return false;
    }
}

/// As above, but a name is also unsafe when the aggregate function it is an
/// alias of is, when it names an aggregate registered as order-dependent,
/// or when it returns an aggregate function state.
bool isOracleUnsafeFunctionName(String name)
{
    /// Window functions are registered as order-dependent too; their order comes from `OVER`.
    if (const auto properties = AggregateFunctionFactory::instance().tryGetProperties(name, NullsAction::EMPTY);
        properties && properties->is_order_dependent && !properties->is_window_function)
        return true;

    while (true)
    {
        if (nonDeterministicFunctionsLower().contains(Poco::toLower(name)))
            return true;
        /// A state serializes as written, e.g. the hash set of `-Distinct` in its cell order, which depends on
        /// the order of the rows: equal states can differ as text. `-SimpleState` returns a plain value.
        if (name.ends_with("State") && !name.ends_with("SimpleState"))
            return true;
        /// The raw spelling is tested first and separately, never replaced by
        /// the canonical one: the set is free to name a function by whichever
        /// spelling reads best, so resolving before the lookup would turn a
        /// listed alias into an unlisted canonical and lose the match.
        /// The alias is resolved at every stripping stage rather than once up
        /// front, because the combinators the fuzzer appends hide the alias
        /// from the factory (`min_byIf` is not a registered name, `min_by` is).
        /// The expansion is then stripped in turn: an alias may well expand to
        /// a name that itself carries a combinator, as `array_concat_agg` does
        /// to `groupArrayArray` (`groupArray` plus `Array`).
        if (const String canonical = resolveAggregateAlias(name);
            canonical != name && namesUnsafeFunctionAfterStripping(canonical))
            return true;
        if (!stripLongestCombinatorSuffix(name))
            return false;
    }
}

/// True if `name` resolves to a regular function that is not deterministic or that the backstop set lists,
/// or to a user-defined function that is not deterministic.
bool namesNonDeterministicRegularFunction(const String & name, const ContextPtr & context)
{
    if (const auto resolver = FunctionFactory::instance().tryGet(name, context))
        if (!resolver->isDeterministic()
            || nonDeterministicFunctionsLower().contains(Poco::toLower(name))
            || nonDeterministicFunctionsLower().contains(Poco::toLower(resolver->getName())))
            return true;
    if (UserDefinedSQLFunctionFactory::instance().tryGet(name))
        /// SQL UDF determinism is not introspectable — treat as non-deterministic.
        return true;
    if (const auto is_deterministic = UserDefinedExecutableFunctionFactory::tryGetIsDeterministic(name, context); is_deterministic && !*is_deterministic)
        return true;

    return false;
}

/// Calls `f` on each child of `ast` until a call returns true, and returns whether one did.
template <typename F>
bool anyChild(const ASTPtr & ast, F && f)
{
    for (const auto & child : ast->children)
    {
        if (f(child))
            return true;
    }
    return false;
}

template <typename F>
void forEachChild(const ASTPtr & ast, F && f)
{
    anyChild(ast, [&](const ASTPtr & child) { f(child); return false; });
}

/// A `{name:Identifier}` placeholder is an empty name part with an `ASTQueryParameter` child, substituted only
/// when the query text is executed. Returns the name parts after substitution, or nothing if a value is missing.
std::optional<Strings> substitutedNameParts(const ASTPtr & ast, const NameToNameMap & query_parameters)
{
    Strings parts = ast->as<ASTIdentifier &>().name_parts;
    auto param = ast->children.begin();
    for (auto & part : parts)
    {
        if (!part.empty())
            continue;
        if (param == ast->children.end())
            return std::nullopt;
        const auto it = query_parameters.find((*param)->as<ASTQueryParameter &>().name);
        ++param;
        if (it == query_parameters.end() || it->second.empty())
            return std::nullopt;
        part = it->second;
    }
    return parts;
}

/// Walk an AST tree and check whether any `ASTFunction` references something
/// non-deterministic. The primary source of truth is `FunctionFactory` —
/// every regular function exposes `isDeterministic`, so newly-added
/// non-deterministic functions are caught automatically without needing to
/// touch the local list. The static `nonDeterministicFunctions` set above
/// is the backstop for two cases `FunctionFactory` cannot reach:
///   1. Table functions (`file`, `url`, `s3`, `numbers`, ...) — registered in
///      `TableFunctionFactory`; would slip through as scalar calls otherwise.
///   2. Aggregate functions whose `State`/`Merge` rewrite legitimately
///      diverges from direct evaluation (`quantile*`, `sum` on floats, ...):
///      semantically deterministic but unsafe for our exact equality oracle.
///      Order-dependent aggregates are read from their registration instead.
/// We strip aggregate combinator suffixes before lookup so e.g.
/// `first_valueOrNull` resolves to `first_value` — the fuzzer routinely
/// appends `*OrNull`/`*Distinct`/`*State` chains and neither
/// `FunctionFactory::tryGet` nor the backstop set knows the chained name.
bool hasNonDeterministicFunctionsImpl(const ASTPtr & ast, const ContextPtr & context)
{
    if (!ast)
        return false;

    /// A query parameter (`{p:Identifier}`, `{v:UInt64}`) is substituted only at analysis time, so the
    /// AST the oracles rewrite is not self-describing: an Identifier parameter can resolve to a
    /// SELECT-list alias (e.g. one introduced by `* REPLACE (expr AS b)`), which the structural gates
    /// cannot see and which a rewrite that drops the projection silently redefines. Skip such queries.
    if (ast->as<ASTQueryParameter>())
        return true;

    /// `SHUFFLE` returns the rows in random order, and with `LIMIT` a random subset of them.
    if (const auto * select = ast->as<ASTSelectQuery>(); select && select->shuffle)
        return true;

    /// Virtual columns that expose the physical part layout (`_part`, `_part_offset`,
    /// `_part_starting_offset`, `_part_granule_offset`, `_part_index`, `_part_uuid`,
    /// `_part_data_version`, `_block_number`, `_block_offset`) change their values whenever a
    /// background merge rewrites the parts between two reads, so two executions of the same query
    /// legitimately differ. (`_partition_id` / `_partition_value` are per-row stable and stay allowed.)
    if (const auto * ident = ast->as<ASTIdentifier>())
    {
        static const std::unordered_set<String> layout_virtual_columns = {
            "_part", "_part_index", "_part_uuid", "_part_offset", "_part_starting_offset",
            "_part_granule_offset", "_part_data_version", "_block_number", "_block_offset"};
        if (layout_virtual_columns.contains(ident->shortName()))
            return true;
    }

    if (const auto * table_expr = ast->as<ASTTableExpression>())
    {
        /// SAMPLE picks a row subset; which rows end up in the subset is not
        /// stable across the plan rewrites the oracles perform, so any sampled
        /// table makes result comparison meaningless.
        if (table_expr->sample_size)
            return true;

        /// A table function as a source (`numbers`, `generateRandom`, `s3`,
        /// `url`, `remote`, `cluster`, `mysql`, `postgresql`, `mongodb`,
        /// `iceberg*`, `fuzzJSON`, ...) is outside what the oracle can
        /// validate: it may read external or mutable data, produce random
        /// rows, or return a different snapshot on each of the oracle's
        /// repeated reads. The static backstop set above only names a handful
        /// of the table functions the fuzzer can emit (and they are not scalar
        /// functions, so `FunctionFactory::tryGet` below never rejects them),
        /// so reject ANY table-function source generically.
        if (table_expr->table_function)
            return true;
    }

    if (const auto * func = ast->as<ASTFunction>())
    {
        const String stripped = stripAggregateCombinators(func->name);
        if (isOracleUnsafeFunctionName(func->name))
            return true;

        /// Experimental `timeSeries*ToGrid` aggregates bucket points onto a
        /// parameterized grid; the result depends on grid parameters and
        /// point ordering, so the metamorphic State/Merge and DQP rewrites
        /// legitimately diverge. Whole family gated by prefix (it is growing).
        /// Aggregate names resolve case-insensitively, so compare lowercased —
        /// `TIMESERIES...` must not slip past the gate.
        const String name_lower = Poco::toLower(func->name);
        const String stripped_lower = Poco::toLower(stripped);
        if (name_lower.starts_with("timeseries") || stripped_lower.starts_with("timeseries"))
            return true;

        /// Comparator-based array sorts are not stable on ties: with a
        /// non-injective lambda key (e.g. `arrayReverseSort(x -> 0, arr)`) the
        /// relative order of tied elements is implementation-defined and can
        /// differ between plans, so the produced array *content* differs. The
        /// single-argument forms sort by value and stay deterministic.
        /// Compared lowercased for the same reason as above; over-matching an
        /// unresolvable spelling merely skips one more query, which is safe.
        static const std::unordered_set<String> lambda_sort_functions = {
            "arraysort", "arrayreversesort", "arraypartialsort", "arraypartialreversesort"};
        if (lambda_sort_functions.contains(name_lower)
            && func->arguments && func->arguments->children.size() >= 2)
            return true;

        for (const auto & name : {std::cref(func->name), std::cref(stripped)})
            if (namesNonDeterministicRegularFunction(name.get(), context))
                return true;
    }

    /// A higher-order function accepts a function by its bare name instead of a lambda, e.g.
    /// `arrayMap(generateUUIDv7, arr)`: the name is an `ASTIdentifier`, not an `ASTFunction`.
    /// A column with the same name as a non-deterministic function only skips one more query, which is safe.
    /// The fuzzer may also turn that name into a `{fuzz_param_N:Identifier}` placeholder: an unknown parameter
    /// skips the query.
    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && !identifier->compound())
    {
        if (identifier->isParam())
        {
            const auto parts = substitutedNameParts(ast, context->getQueryParameters());
            if (!parts || namesNonDeterministicRegularFunction(parts->front(), context))
                return true;
        }
        else if (namesNonDeterministicRegularFunction(identifier->name(), context))
            return true;
    }

    /// `* APPLY(f)` keeps the function name outside of `children`.
    if (const auto * apply = ast->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
    {
        if (isOracleUnsafeFunctionName(apply->func_name))
            return true;
        for (const auto & name : {apply->func_name, stripAggregateCombinators(apply->func_name)})
            if (namesNonDeterministicRegularFunction(name, context))
                return true;
    }

    return anyChild(ast, [&](const ASTPtr & child) { return hasNonDeterministicFunctionsImpl(child, context); });
}

/// (`splitIntoRows` moved to QueryOracles/OracleExec.cpp along with the execution helpers.)

/// ARRAY JOIN multiplies rows (one input → many output), breaking partition identity.
bool hasArrayJoin(const ASTSelectQuery & select)
{
    ASTPtr tables = select.tables();
    if (!tables)
        return false;
    for (const auto & child : tables->children)
    {
        const auto * elem = child->as<ASTTablesInSelectQueryElement>();
        if (elem && elem->array_join)
            return true;
    }
    return false;
}

/// Recursively walks `ast` looking for any window-function call whose
/// `OVER (...)` definition lacks an `ORDER BY`, or that references a named
/// window (which we can't verify without scope resolution).
///
/// `row_number()`, `rank()`, etc. over a partition without an explicit ORDER BY
/// produce values in implementation-defined row order — re-running the same
/// query (or wrapping it in `SELECT * FROM (...)`) is permitted to assign
/// different row numbers. The Subquery-wrap oracle's row-set comparison
/// correctly detects this divergence but the divergence is allowed, so we
/// must skip these queries (issue #105743).
/// Scan every slot of an ASTSelectQuery that can host a window function:
/// SELECT list, `WITH` clause, QUALIFY clause, named WINDOW definitions, and the FROM clause.
/// The bare `hasWindowFunctionWithoutOrderBy(select.select())` we used previously
/// missed `QUALIFY row_number() OVER () = 1` and `WINDOW w AS (...)` cases, and
/// scanning only the top-level SELECT list missed a window hidden in a FROM
/// subquery or CTE such as `SELECT rn FROM (SELECT row_number() OVER () AS rn FROM t)`,
/// which re-executes to a different row numbering just the same (`hasWindowFunctionWithoutOrderBy`
/// recurses into children, so passing the FROM AST reaches nested SELECTs).
bool hasWindowFunctionWithoutOrderBy(const ASTPtr & ast);
bool hasWindowFunctionWithoutOrderByAnywhere(const ASTSelectQuery & select)
{
    if (select.select() && hasWindowFunctionWithoutOrderBy(select.select()))
        return true;
    if (select.qualify() && hasWindowFunctionWithoutOrderBy(select.qualify()))
        return true;
    if (select.window() && hasWindowFunctionWithoutOrderBy(select.window()))
        return true;
    if (select.tables() && hasWindowFunctionWithoutOrderBy(select.tables()))
        return true;
    /// A CTE body runs wherever its name is read, so a window in it renumbers rows the same way.
    if (select.with() && hasWindowFunctionWithoutOrderBy(select.with()))
        return true;
    return false;
}

/// True if a window function is anywhere in the subtree (a subquery or a CTE too). Its ORDER BY may have ties,
/// and another plan (hash aggregation against aggregation in order, a PREWHERE, a skip index, ...) emits the tied
/// rows in another legal order, which the window numbers differently: the oracles that compare one query under two
/// plans cannot check it.
bool hasWindowFunctionAnywhere(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * function = ast->as<ASTFunction>(); function && function->isWindowFunction())
        return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasWindowFunctionAnywhere(child); });
}

/// True if the subtree contains at least one column identifier.
/// Not `anyChild`: an `APPLY` lambda always holds its own parameter, which is not a column.
bool containsIdentifier(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (ast->as<ASTIdentifier>())
        return true;
    for (const auto & child : ast->children)
        if (containsIdentifier(child))
            return true;
    return false;
}

bool hasWindowFunctionWithoutOrderBy(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * func = ast->as<ASTFunction>())
    {
        /// Inline OVER (...) definition.
        if (func->window_definition)
        {
            const auto * def = func->window_definition->as<ASTWindowDefinition>();
            if (!def || !def->order_by)
                return true;
            /// An ORDER BY whose every key is a constant (the fuzzer loves
            /// `ORDER BY toLowCardinality('...')`) orders nothing: all rows
            /// tie, so the order is as implementation-defined as having no
            /// ORDER BY at all.
            bool any_identifier = false;
            for (const auto & key : def->order_by->children)
                any_identifier = any_identifier || containsIdentifier(key);
            if (!any_identifier)
                return true;
        }
        /// Named window reference `OVER w` — we can't verify w's ORDER BY
        /// without resolving the SELECT's WINDOW clause; conservatively reject.
        else if (!func->window_name.empty())
        {
            return true;
        }
    }
    return anyChild(ast, [](const ASTPtr & child) { return hasWindowFunctionWithoutOrderBy(child); });
}

/// Collects every alias defined anywhere in the subtree (e.g. `1025 AS x`
/// nested inside an array literal in the SELECT list). Also collects the
/// column names redefined by a `* REPLACE (expr AS name)` transformer: like a
/// regular alias, such a name is visible in WHERE (ClickHouse makes SELECT
/// aliases visible there), so NoREC's `countIf` rewrite — which drops the
/// SELECT list and thus the REPLACE — would bind the WHERE reference to the
/// original column instead, a false mismatch.
void collectAliases(const ASTPtr & ast, std::unordered_set<String> & out)
{
    if (!ast)
        return;
    const String & alias = ast->tryGetAlias();
    if (!alias.empty())
        out.insert(alias);
    if (const auto * replacement = ast->as<ASTColumnsReplaceTransformer::Replacement>())
        out.insert(replacement->name);
    forEachChild(ast, [&](const ASTPtr & child) { collectAliases(child, out); });
}

/// True if the subtree references any of the given names, as an identifier or as a function:
/// an alias of a lambda is callable. A `{name:Identifier}` placeholder with an unknown value counts as a reference.
bool referencesAnyAlias(const ASTPtr & ast, const std::unordered_set<String> & aliases, const NameToNameMap & query_parameters)
{
    if (!ast)
        return false;
    if (const auto * ident = ast->as<ASTIdentifier>())
    {
        if (!ident->isParam())
        {
            if (aliases.contains(ident->name()) || aliases.contains(ident->shortName()))
                return true;
        }
        else
        {
            const auto parts = substitutedNameParts(ast, query_parameters);
            if (!parts || aliases.contains(Poco::cat(String("."), parts->begin(), parts->end())) || aliases.contains(parts->back()))
                return true;
        }
    }
    else if (const auto * func = ast->as<ASTFunction>())
    {
        if (aliases.contains(func->name))
            return true;
    }
    else if (const auto * apply = ast->as<ASTColumnsApplyTransformer>())
    {
        if (aliases.contains(apply->func_name))
            return true;
    }
    return anyChild(ast, [&](const ASTPtr & child) { return referencesAnyAlias(child, aliases, query_parameters); });
}

/// Settings that cap how much a query reads/produces, plus their overflow
/// modes. With `*_overflow_mode = 'break'` they silently truncate results,
/// and the truncation is asymmetric between oracle rewrites — e.g. a trivial
/// `count()` reads no rows at all while the TLP partitions read and get cut
/// at `max_rows_to_read`. A query carrying any of these inline (top level or
/// in a subquery) cannot be compared; session-level leakage from a seed's
/// `SET` is neutralized in `makeOracleContext`.
const std::unordered_set<String> & truncatingSettings()
{
    static const std::unordered_set<String> truncating_settings = {
        "max_rows_to_read", "max_bytes_to_read", "read_overflow_mode",
        "max_rows_to_read_leaf", "max_bytes_to_read_leaf", "read_overflow_mode_leaf",
        "max_rows_to_group_by", "group_by_overflow_mode",
        "max_rows_to_sort", "max_bytes_to_sort", "sort_overflow_mode",
        "max_result_rows", "max_result_bytes", "result_overflow_mode",
        "max_rows_in_distinct", "max_bytes_in_distinct", "distinct_overflow_mode",
        "max_rows_to_transfer", "max_bytes_to_transfer", "transfer_overflow_mode",
        "max_rows_in_join", "max_bytes_in_join", "join_overflow_mode",
        "max_rows_in_set", "max_bytes_in_set", "set_overflow_mode",
        "max_execution_time", "max_execution_time_leaf", "timeout_overflow_mode", "timeout_overflow_mode_leaf",
        "max_estimated_execution_time",
        /// The `limit` / `offset` SETTINGS (distinct from LIMIT/OFFSET clauses)
        /// apply a final LIMIT/OFFSET to every query result. That truncation is
        /// not distributive over the oracle rewrites — the reference and the
        /// partitioned UNION are limited/offset over differently-ordered results,
        /// so they keep different row subsets (observed: `SET offset = 10` made a
        /// single batch produce 174 TLP mismatches).
        "limit", "offset",
        /// Not truncation per se, but the same "results depend on which granules
        /// the predicate prunes" effect: with exact mode off, skip indexes under
        /// FINAL may keep stale row versions whose newer version lives in a
        /// pruned granule — documented behaviour, not comparable across rewrites.
        "use_skip_indexes_if_final", "use_skip_indexes_if_final_exact_mode",
        /// Changes aggregate semantics asymmetrically across oracle rewrites:
        /// `count()` over zero input rows becomes NULL while NoREC's `countIf`
        /// aggregates every row and returns 0. Pinned off in `makeOracleContext`
        /// for session leakage, but an inline `SETTINGS` clause survives in the
        /// clones and overrides the pin, so gate it here too.
        "aggregate_functions_null_for_empty",
        /// Same asymmetry from the other direction: with this on, an aggregation
        /// with no GROUP BY over an *empty* input returns ZERO rows instead of one
        /// default row. NoREC's `count()` over an empty (always-false WHERE)
        /// subquery then yields no row, while the `countIf` form over the
        /// non-empty table yields one `0` row — a false mismatch. (This was the
        /// cause of the long-unreproducible NoREC count()=NULL family, surfaced
        /// once mismatch reproducers started carrying their active settings.)
        "empty_result_for_aggregation_by_empty_set",
        /// Appends an extremes block (blank separator + min/max rows) to every
        /// result; the oracle's row collection would count those as data rows.
        "extremes",
    };
    return truncating_settings;
}

bool hasTruncatingInlineSettings(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * set_query = ast->as<ASTSetQuery>())
        for (const auto & change : set_query->changes)
            if (truncatingSettings().contains(change.name))
                return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasTruncatingInlineSettings(child); });
}

/// Settings whose uniform removal from both sides of an oracle comparison
/// cannot change the produced rows — they only bound resources or control
/// logging. `stripOrderAndLimit` deletes the top-level inline `SETTINGS`
/// clause from every clone it prepares, so a query is only comparable when
/// everything that clause carries is in this allowlist: a semantically
/// significant setting (`join_use_nulls`, `apply_mutations_on_fly`,
/// `optimize_*`, `final`, ...) would make the oracle validate a different
/// query than the one that actually succeeded. Anything not explicitly listed
/// here (and not already rejected by `truncatingSettings`) causes the whole
/// query to be skipped — fail closed, since new settings appear all the time.
const std::unordered_set<String> & strippableResourceSettings()
{
    static const std::unordered_set<String> strippable_resource_settings = {
        "max_memory_usage", "max_memory_usage_for_user", "max_untracked_memory",
        "max_bytes_before_external_group_by", "max_bytes_before_external_sort",
        "max_bytes_ratio_before_external_group_by", "max_bytes_ratio_before_external_sort",
        "max_threads", "max_insert_threads", "max_final_threads", "max_block_size",
        "max_query_size", "max_ast_depth", "max_ast_elements", "max_expanded_ast_elements",
        "max_parser_depth", "max_parser_backtracks", "max_execution_speed",
        "log_comment", "log_queries", "log_query_threads", "log_processors_profiles",
        "send_logs_level", "priority", "os_thread_priority",
    };
    return strippable_resource_settings;
}

/// True if any inline `SETTINGS` clause (top level or nested) carries a
/// setting outside `strippableResourceSettings`. Checked recursively for
/// symmetry with `hasTruncatingInlineSettings`: nested clauses are never
/// stripped, but proving a nested semantic setting harmless would require
/// per-oracle reasoning, so skip conservatively.
bool hasNonStrippableInlineSettings(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * set_query = ast->as<ASTSetQuery>())
        for (const auto & change : set_query->changes)
            if (!strippableResourceSettings().contains(change.name))
                return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasNonStrippableInlineSettings(child); });
}

/// Nested SETTINGS clauses are preserved in oracle clones. In particular, a
/// nested thread-count setting overrides the single-thread pin in
/// `makeOracleContext`, reopening the nested-pipeline lifetime race which that
/// pin is intended to avoid. The top-level clause is stripped uniformly, so it
/// remains safe to allow there.
bool hasNestedThreadSettings(const ASTPtr & ast, const ASTPtr & top_level_settings)
{
    if (!ast)
        return false;
    if (ast != top_level_settings)
    {
        if (const auto * set_query = ast->as<ASTSetQuery>())
            for (const auto & change : set_query->changes)
                if (change.name == "max_threads" || change.name == "max_insert_threads" || change.name == "max_final_threads")
                    return true;
    }
    return anyChild(ast, [&](const ASTPtr & child) { return hasNestedThreadSettings(child, top_level_settings); });
}

/// True if `ast` is built only from literals and function calls, so it means the same in any query.
bool isScopeFreeExpression(const ASTPtr & ast)
{
    if (ast->as<ASTLiteral>())
        return true;
    if (!ast->as<ASTFunction>() && !ast->as<ASTExpressionList>())
        return false;
    for (const auto & child : ast->children)
        if (!isScopeFreeExpression(child))
            return false;
    return true;
}

/// True if `clause` defines an alias that is referenced anywhere else in the
/// SELECT. ClickHouse aliases are visible query-wide, so an oracle rewrite
/// that removes or replaces such a clause (TLP's reference query drops WHERE
/// or HAVING entirely) silently rebinds those references — e.g. the fuzzer
/// produces `SELECT (SELECT x) FROM t WHERE f(... AS x)`: with the WHERE
/// present `x` is the alias, without it `x` is the table column.
bool clauseDefinesAliasUsedElsewhere(const ASTSelectQuery & select, const ASTPtr & clause, const NameToNameMap & query_parameters)
{
    if (!clause)
        return false;
    std::unordered_set<String> aliases;
    collectAliases(clause, aliases);
    if (aliases.empty())
        return false;
    for (const auto & child : select.children)
    {
        if (child == clause)
            continue;
        if (referencesAnyAlias(child, aliases, query_parameters))
            return true;
    }
    return false;
}

/// PASTE JOIN pairs rows by position — WHERE filtering changes positions, breaking the invariant.
bool hasPasteJoin(const ASTSelectQuery & select)
{
    ASTPtr tables = select.tables();
    if (!tables)
        return false;
    for (const auto & child : tables->children)
    {
        const auto * elem = child->as<ASTTablesInSelectQueryElement>();
        if (elem && elem->table_join)
        {
            const auto * join = elem->table_join->as<ASTTableJoin>();
            if (join && isPaste(join->kind))
                return true;
        }
    }
    return false;
}

/// True if the subtree contains a bare `*` or qualified `t.*`. Asterisk
/// expansion is context-sensitive: when an oracle wraps the query in a
/// subquery or re-projects it (TLP partitions, NoREC, subquery wrap), a `*`
/// inside GROUP BY / a projection re-expands over a different column set, so
/// the rewrite is not equivalent to the original — a false mismatch. The
/// fuzzer readily produces these (e.g. `GROUP BY toString(g, *, NULL)`).
bool containsAsterisk(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (ast->as<ASTAsterisk>() || ast->as<ASTQualifiedAsterisk>())
        return true;
    return anyChild(ast, [](const ASTPtr & child) { return containsAsterisk(child); });
}

/// True if any ORDER BY element anywhere in the query uses `WITH FILL`.
/// `WITH FILL` synthesises extra rows to fill gaps in the ordered sequence,
/// so the result *set* (not just its order) depends on the ORDER BY. The
/// oracles strip ORDER BY and compare row sets, which removes the FILL on one
/// side but not necessarily the other (e.g. inside a window definition or a
/// subquery) — a false mismatch. Checked recursively.
bool hasWithFillAnywhere(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * order_elem = ast->as<ASTOrderByElement>())
        if (order_elem->with_fill)
            return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasWithFillAnywhere(child); });
}

/// True if any SELECT anywhere in the query uses `GROUP BY ... WITH TOTALS`
/// (also `ROLLUP` / `CUBE` / `GROUPING SETS`). `WITH TOTALS` is not distributive over a WHERE:
/// a filter pushed below the totals step recomputes the totals over the filtered rows, and
/// `UNION ALL` keeps one branch's totals only. `ROLLUP` / `CUBE` / `GROUPING SETS` synthesise
/// subtotal rows that are global aggregates, not per-input-row values, so re-scanning the source
/// in each partition recomputes them over a subset. The per-oracle guards already reject a
/// TOP-LEVEL modifier, but one hidden in a CTE or subquery (whose outer query the oracle
/// rewrites) slips past them, so gate it recursively at the top of `check`.
bool hasGroupByTotalsModifierAnywhere(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * select = ast->as<ASTSelectQuery>())
        if (select->group_by_with_totals || select->group_by_with_rollup
            || select->group_by_with_cube || select->group_by_with_grouping_sets)
            return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasGroupByTotalsModifierAnywhere(child); });
}

/// True if any SELECT keeps a subset of its rows chosen by position.
bool hasRowLimitAnywhere(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * select = ast->as<ASTSelectQuery>())
        if (select->limitLength() || select->limitOffset() || select->limitBy() || select->limitAfter() || select->limitUntil())
            return true;
    return anyChild(ast, [](const ASTPtr & child) { return hasRowLimitAnywhere(child); });
}

/// A distributed plan feeds a `LIMIT` one stream per source task, so the rows it keeps can change with the query
/// around it, and the oracle's rewritten reads of the same subquery can keep different rows.
bool hasRowLimitInDistributedPlan(const ASTPtr & ast, const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::make_distributed_plan] && hasRowLimitAnywhere(ast);
}

/// True if any table expression in the query uses `FINAL`. FINAL's dedup is
/// global over the table's row versions and is NOT distributive over a WHERE
/// predicate: the TLP rewrites split rows into `p` / `NOT p` / `p IS NULL`
/// branches with `UNION ALL`, and FINAL applied within each branch can keep a
/// different "winning" version per branch, so a key whose versions straddle
/// the partitions survives in more than one branch — the partitioned result
/// then has more rows than the reference. Not a bug, just non-distributive;
/// skip the whole query. Checked recursively (FINAL may be in a subquery).
bool usesFinalAnywhere(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * table_expr = ast->as<ASTTableExpression>())
        if (table_expr->final)
            return true;
    return anyChild(ast, [](const ASTPtr & child) { return usesFinalAnywhere(child); });
}

/// ASOF JOIN tie-breaking among equal asof-column values is
/// implementation-defined, so which right-side row a left row pairs with can
/// change between plans — observed as a `Subquery wrap` false mismatch.
/// `ANY` pairs with an arbitrary match (`ANY INNER` keeps one row per key), so it is plan-dependent too.
/// `SEMI` takes the other side's columns from an arbitrary match, like `ANY`.
/// A join written without a strictness gets `join_default_strictness`, or `ALL` if it is `LATERAL`.
/// Checked recursively: such a join in any subquery taints the whole query.
bool hasNonDeterministicJoinAnywhere(const ASTPtr & ast, JoinStrictness default_strictness)
{
    if (!ast)
        return false;
    if (const auto * join = ast->as<ASTTableJoin>())
    {
        auto strictness = join->strictness;
        if (strictness == JoinStrictness::Unspecified && !join->lateral && join->kind != JoinKind::Cross && join->kind != JoinKind::Comma)
            strictness = default_strictness;
        if (strictness == JoinStrictness::Asof || strictness == JoinStrictness::Any || strictness == JoinStrictness::RightAny
            || strictness == JoinStrictness::Semi)
            return true;
    }
    return anyChild(ast, [&](const ASTPtr & child) { return hasNonDeterministicJoinAnywhere(child, default_strictness); });
}

/// True if the FROM clause uses a subquery that itself contains UNION ALL /
/// UNION DISTINCT / INTERSECT / EXCEPT. We skip those: when the union
/// branches have mismatched column types, the subquery output column ends up
/// as `Variant(...)`, and the same predicate can produce different rows
/// depending on whether it is applied directly to the union output, through
/// an intermediate `SELECT *`, or pushed into individual branches before the
/// type unification. The oracle's reference-vs-rewrite comparison cannot
/// distinguish those alternative semantics from real correctness bugs.
bool subtreeContainsSetOperation(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * union_query = ast->as<ASTSelectWithUnionQuery>())
        if (union_query->list_of_selects && union_query->list_of_selects->children.size() > 1)
            return true;
    if (ast->as<ASTSelectIntersectExceptQuery>())
        return true;
    return anyChild(ast, [](const ASTPtr & child) { return subtreeContainsSetOperation(child); });
}

bool fromContainsUnionSubquery(const ASTSelectQuery & select)
{
    ASTPtr tables = select.tables();
    if (!tables)
        return false;
    for (const auto & table_child : tables->children)
    {
        const auto * tables_element = table_child->as<ASTTablesInSelectQueryElement>();
        if (!tables_element || !tables_element->table_expression)
            continue;
        const auto * table_expr = tables_element->table_expression->as<ASTTableExpression>();
        if (!table_expr || !table_expr->subquery)
            continue;
        /// Search the whole subquery subtree, not just the immediate child:
        /// the union can hide one or more wrapper levels down, e.g.
        /// `FROM (SELECT * FROM (SELECT 1 AS x UNION ALL SELECT '1' AS x))`
        /// has the same `Variant(...)` / pushdown ambiguity as a direct union.
        /// INTERSECT / EXCEPT parse into `ASTSelectIntersectExceptQuery` (not a
        /// multi-child union list), so they are matched as their own node kind.
        if (subtreeContainsSetOperation(table_expr->subquery))
            return true;
    }
    return false;
}

/// True if any table in the FROM clause refers to a database whose contents
/// are not stable across two adjacent reads. This includes the `system`
/// database (snapshots of live server state like `processes`, `merges`,
/// `metric_log`, etc.) and `INFORMATION_SCHEMA`. Even when the rows look
/// identical between calls, the underlying values (timings, counters,
/// thread ids) drift, which causes spurious oracle mismatches between the
/// reference and rewritten queries.
/// Recursively true if any table identifier anywhere in the query (including
/// CTEs and subqueries, which `referencesNonDeterministicDatabase` does not
/// reach) lives in `system` / `INFORMATION_SCHEMA`. Those are live snapshots
/// (`system.events`, `system.metrics`, ...) that drift between the reference
/// and rewrite executions — a false mismatch (observed: a CTE
/// `WITH x AS (SELECT ... FROM system.events ...)`).
/// An unqualified table name (`FROM processes`) resolves against the session's
/// current database, so `current_database` must be supplied by the caller —
/// after `USE system`, bare `FROM processes` reads `system.processes` and must
/// be rejected just like the qualified spelling.
bool referencesSystemDatabaseAnywhere(const ASTPtr & ast, const String & current_database)
{
    if (!ast)
        return false;
    if (const auto * table_id = ast->as<ASTTableIdentifier>())
    {
        String db = table_id->getDatabaseName();
        if (db.empty())
            db = current_database;
        if (db == "system" || db == "INFORMATION_SCHEMA" || db == "information_schema")
            return true;
    }
    return anyChild(ast, [&](const ASTPtr & child) { return referencesSystemDatabaseAnywhere(child, current_database); });
}

/// `current_database` resolves unqualified table names, same as in
/// `referencesSystemDatabaseAnywhere` above. It defaults to empty at the
/// `isSafeForOracle` call site, which has no context — the recursive
/// context-aware check in `QueryOracleChecker::check` covers that case.
bool referencesNonDeterministicDatabase(const ASTSelectQuery & select, const String & current_database = {})
{
    ASTPtr tables = select.tables();
    if (!tables)
        return false;
    for (const auto & table_child : tables->children)
    {
        const auto * tables_element = table_child->as<ASTTablesInSelectQueryElement>();
        if (!tables_element || !tables_element->table_expression)
            continue;
        const auto * table_expr = tables_element->table_expression->as<ASTTableExpression>();
        if (!table_expr)
            continue;

        /// Subquery / table function as the source — let the per-oracle logic decide.
        if (!table_expr->database_and_table_name)
            continue;

        const auto * table_id = table_expr->database_and_table_name->as<ASTTableIdentifier>();
        if (!table_id)
            continue;

        String database = table_id->getDatabaseName();
        if (database.empty())
            database = current_database;
        if (database == "system" || database == "INFORMATION_SCHEMA" || database == "information_schema")
            return true;
    }
    return false;
}

/// True if any table referenced anywhere in the query has the `Distributed`
/// engine — not only in the top-level FROM, but also inside subqueries and
/// CTEs. A `Distributed` table hidden under a subquery (e.g.
/// `SELECT * FROM (SELECT * FROM dist_tbl) WHERE p`) still routes to remote
/// shards, so the reference and rewritten queries can route or combine shard
/// results differently and report a false mismatch. We therefore walk every
/// `ASTTableIdentifier` in the tree. The engine is not visible at the AST
/// level, so each is resolved through the catalog. A catalog lookup that
/// throws is treated conservatively as "distributed" (fail closed): we cannot
/// prove the table is safe, so we skip the query rather than risk a false
/// `AST_FUZZER_ORACLE_MISMATCH`.
/// Engines whose read is not stable across the oracle's repeated reads or plan
/// rewrites: `Distributed` routes to remote shards (on the test clusters that
/// all point at localhost a row is read once per shard, so reference vs rewrite
/// can route/dedup differently), and `Buffer` splits rows between an in-memory
/// buffer and the backing table with a background flush thread, so two reads
/// can legitimately return different rows.
const std::unordered_set<String> non_deterministic_table_engines = {"Distributed", "Buffer"};

bool referencesNonDeterministicEngineAnywhere(const ASTPtr & ast, const ContextPtr & context)
{
    if (!ast)
        return false;
    if (const auto * table_id = ast->as<ASTTableIdentifier>())
    {
        String database = table_id->getDatabaseName();
        if (database.empty())
            database = context->getCurrentDatabase();
        try
        {
            auto storage = DatabaseCatalog::instance().tryGetTable({database, table_id->getTableName()}, context);
            if (storage && non_deterministic_table_engines.contains(storage->getName()))
                return true;
        }
        catch (...)
        {
            /// Ok: fail closed. If the table cannot be resolved we cannot prove it
            /// is not one of these engines, so treat it as unsafe and skip the
            /// query rather than risk a false oracle mismatch. Deliberately not
            /// logged: this runs per-AST-node on a hot path.
            return true;
        }
    }
    return anyChild(ast, [&](const ASTPtr & child) { return referencesNonDeterministicEngineAnywhere(child, context); });
}

constexpr size_t MAX_DEFINITION_SCREEN_DEPTH = 8;

/// A query names relations and columns; reading them evaluates the definitions
/// stored behind those names, and each read re-evaluates them, so the oracle's
/// two reads of one name can observe different values while the query's own AST
/// holds only an `ASTTableIdentifier`. A view reading another view recurses, and
/// the depth cap bounds a chain closed into a cycle by `CREATE OR REPLACE`.
bool referencesUnscreenedDefinitionAnywhere(const ASTPtr & ast, const ContextPtr & context, size_t depth = 0)
{
    if (!ast)
        return false;
    if (depth > MAX_DEFINITION_SCREEN_DEPTH)
        return true;

    if (const auto * table_id = ast->as<ASTTableIdentifier>())
    {
        try
        {
            /// Resolve the name as a read resolves it: a temporary view lives in the session
            /// namespace, not a database, and a `{name:Identifier}` placeholder has no name
            /// until substitution. A name that does not resolve cannot be proven safe.
            const StorageID resolved = context->tryResolveStorageID(StorageID{table_id->getDatabaseName(), table_id->getTableName()});
            if (!resolved)
                return true;

            if (auto storage = DatabaseCatalog::instance().tryGetTable(resolved, context))
            {
                /// An engine that returns rows it does not store evaluates a definition that
                /// is neither in this AST nor in its own metadata, so its engine name does
                /// not say what a read of it evaluates.
                if (storage->readsFromOtherTables())
                    return true;

                /// A `MaterializedView` read is forwarded to whatever its target name resolves to
                /// at read time, and a refresh replaces that table, so this metadata does not
                /// describe what a read of this name evaluates.
                if (storage->getName() == "MaterializedView")
                    return true;

                auto metadata = storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
                ASTs definitions;

                /// Match the engine name: `isView()` is also true for `MaterializedView`.
                if (storage->getName() == "View")
                {
                    /// A `DEFINER` view evaluates its body as the definer, so the row policies a read
                    /// of it applies are that user's, while the screen below resolves them for the
                    /// current one. `NONE` runs with no user at all, where no policy applies.
                    if (metadata->sql_security_type == SQLSecurityType::DEFINER)
                        return true;

                    /// `hasSelectQuery()` tests `select_query`, which `StorageView`
                    /// never sets; `inner_query` is what `readImpl` evaluates.
                    const auto & inner_query = metadata->getSelectQuery().inner_query;
                    if (!inner_query)
                        return true;
                    definitions.push_back(inner_query);
                }

                /// A read evaluates an `ALIAS` expression always, and any other kind for a column
                /// the part does not store, which this metadata does not say. Supplying one also
                /// pulls in the defaults its own expression needs, reaching an `EPHEMERAL` one.
                for (const auto & column : metadata->getColumns())
                    if (column.default_desc.expression)
                        definitions.push_back(column.default_desc.expression);

                /// A row policy filters every read of this name for the current user, with an
                /// expression stored on the policy rather than in this metadata; the lookup a read
                /// performs resolves a policy on the table and, failing that, one on the database.
                auto row_policy = context->getRowPolicyFilter(
                    resolved.getDatabaseName(), resolved.getTableName(), RowPolicyFilterType::SELECT_FILTER);
                if (row_policy && row_policy->expression)
                    definitions.push_back(row_policy->expression);

                /// A stored definition (view body, column default, row policy) is expanded into the
                /// query the oracle rewrites, so it must pass the same screens as the outer AST — the
                /// outer AST only names the view/column, so checking it alone cannot compensate. A
                /// view `SELECT x FROM t SETTINGS max_threads = 4`, an arbitrary-match join, a nested
                /// thread setting, a WITH TOTALS modifier or a window function (whose ties another plan
                /// numbers differently) hidden in a definition would otherwise survive expansion and
                /// defeat the corresponding guard.
                for (const auto & definition : definitions)
                    if (hasNonDeterministicFunctionsImpl(definition, context)
                        || hasNonDeterministicJoinAnywhere(definition, context->getSettingsRef()[Setting::join_default_strictness])
                        || hasNonStrippableInlineSettings(definition)
                        || hasNestedThreadSettings(definition, nullptr)
                        || hasGroupByTotalsModifierAnywhere(definition)
                        || hasWindowFunctionAnywhere(definition)
                        || referencesSystemDatabaseAnywhere(definition, context->getCurrentDatabase())
                        || referencesNonDeterministicEngineAnywhere(definition, context)
                        || hasRowLimitInDistributedPlan(definition, context)
                        || referencesUnscreenedDefinitionAnywhere(definition, context, depth + 1))
                        return true;
            }
        }
        catch (...)
        {
            /// Ok: fail closed. A name or metadata we cannot read cannot be proven safe, so
            /// skip the query rather than risk a false oracle mismatch. Deliberately not
            /// logged: this runs per-AST-node on a hot path.
            return true;
        }
    }

    /// `IN t` names a table and means `IN (SELECT * FROM t)`. That operand is still a plain
    /// `ASTIdentifier` here, because the rewrite to `ASTTableIdentifier` happens during
    /// analysis, after this check runs.
    if (const auto * func = ast->as<ASTFunction>())
    {
        if (functionIsInOrGlobalInOperator(func->name) && func->arguments && func->arguments->children.size() > 1)
        {
            if (const auto * identifier = func->arguments->children[1]->as<ASTIdentifier>())
            {
                /// A name that cannot be read as a table name, such as a `{name:Identifier}`
                /// placeholder before substitution, cannot be proven safe either.
                const ASTPtr table_id = identifier->createTable();
                if (!table_id)
                    return true;

                /// An operand naming an alias or a CTE needs no exclusion: it resolves to no storage, which the branch above passes over.
                if (referencesUnscreenedDefinitionAnywhere(table_id, context, depth))
                    return true;
            }
        }
    }

    return anyChild(ast, [&](const ASTPtr & child) { return referencesUnscreenedDefinitionAnywhere(child, context, depth); });
}

void removeWithClauses(const ASTPtr & ast)
{
    if (auto * select = ast->as<ASTSelectQuery>())
        select->setExpression(ASTSelectQuery::Expression::WITH, {});
    for (const auto & child : ast->children)
        removeWithClauses(child);
}

/// A copy of `ast` in which every reference to a common table expression (and every `IN` operand naming
/// a `WITH` alias) is replaced by its definition, as the query's own `WITH` processing does.
/// The `WITH` clauses are then dropped, so a table read only through a `WITH` alias is not recorded.
ASTPtr expandWithElements(const ASTPtr & ast, const ContextPtr & context)
{
    ASTPtr expanded = ast->clone();
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::enable_global_with_statement])
        ApplyWithGlobalVisitor::visit(expanded, settings[Setting::max_expanded_ast_elements]);
    ExpandedASTBudget budget(settings[Setting::max_expanded_ast_elements], *expanded);
    ApplyWithSubqueryVisitor::visit(expanded, context, budget);
    removeWithClauses(expanded);
    return expanded;
}

/// The aliases of the table expressions of one `FROM`, except an unqualified table aliased as its own name.
/// A table name in that `FROM` resolves to such an alias before the database catalog.
NameSet getTableExpressionAliases(const ASTTablesInSelectQuery & tables)
{
    NameSet aliases;
    for (const auto & element : tables.children)
    {
        const auto * table_element = element->as<ASTTablesInSelectQueryElement>();
        if (!table_element || !table_element->table_expression)
            continue;
        for (const auto & child : table_element->table_expression->children)
        {
            const String alias = child->tryGetAlias();
            const auto * table_id = child->as<ASTTableIdentifier>();
            if (!alias.empty() && !(table_id && !table_id->compound() && table_id->shortName() == alias))
                aliases.insert(alias);
        }
    }
    return aliases;
}

/// Appends each table a read of `ast` (an `expandWithElements` output) reaches, then a version of its data that changes with
/// each committed write of rows: the active part names of a `MergeTree` table (immutable, never reused), the generation, first
/// block number and row count of a `Memory` one, the file sizes of a `Log`, `TinyLog` or `StripeLog` one.
/// Not recorded: other engines, `APPLY` members (not reached by the `WITH` expansion) and a name as an `IN` operand (may be a column).
/// Nor the tables of `skipped` (`database.table`), nor, with `fixture_tables` set, a table a live fixture holds in the current
/// database, which is added to `fixture_tables` instead.
void collectReadParts(
    const ASTPtr & ast, const ContextPtr & context, Strings & parts, const NameSet & skipped, NameSet * fixture_tables,
    size_t depth = 0, const NameSet & from_aliases = {})
{
    if (!ast || depth > MAX_DEFINITION_SCREEN_DEPTH)
        return;

    if (const auto * table_id = ast->as<ASTTableIdentifier>();
        table_id && (table_id->compound() || !from_aliases.contains(table_id->shortName())))
    {
        const StorageID resolved = context->tryResolveStorageID(StorageID{table_id->getDatabaseName(), table_id->getTableName()});
        const String full_name = resolved ? resolved.getFullTableName() : String{};
        const bool is_fixture_table = resolved
            && (skipped.contains(full_name)
                || (fixture_tables && resolved.database_name == context->getCurrentDatabase()
                    && isLiveFixtureTableName(resolved.table_name)));
        if (is_fixture_table && fixture_tables)
            fixture_tables->insert(full_name);
        if (auto storage = resolved && !is_fixture_table ? DatabaseCatalog::instance().tryGetTable(resolved, context) : nullptr)
        {
            if (const auto merge_tree = castStorage<MergeTreeData>(storage, DeferredTable::Load))
            {
                parts.push_back(storage->getStorageID().getNameForLogs());
                for (const auto & part : merge_tree->getDataPartsVectorForInternalUsage(
                         {MergeTreeData::DataPartState::Active},
                         {MergeTreeData::DataPartKind::Regular, MergeTreeData::DataPartKind::Patch}))
                    parts.push_back(part->name);
            }
            else if (const auto memory = castStorage<StorageMemory>(storage, DeferredTable::Load))
            {
                const auto metadata = memory->getInMemoryMetadataPtr(nullptr, /* bypass_metadata_cache = */ false);
                const auto snapshot = memory->getStorageSnapshot(metadata, nullptr);
                const auto & data = assert_cast<const StorageMemory::SnapshotData &>(*snapshot->data);
                parts.push_back(storage->getStorageID().getNameForLogs());
                parts.push_back(fmt::format("{}_{}_{}", data.generation, data.first_block_number, data.rows));
            }
            else if (const auto log_table = castStorage<StorageLog>(storage, DeferredTable::Load))
            {
                parts.push_back(storage->getStorageID().getNameForLogs());
                parts.push_back(std::to_string(log_table->totalBytes(context).value_or(0)));
            }
            else if (const auto stripe_log_table = castStorage<StorageStripeLog>(storage, DeferredTable::Load))
            {
                parts.push_back(storage->getStorageID().getNameForLogs());
                parts.push_back(std::to_string(stripe_log_table->totalBytes(context).value_or(0)));
            }
            else if (storage->getName() == "View")
            {
                const auto metadata = storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
                collectReadParts(
                    expandWithElements(metadata->getSelectQuery().inner_query, context), context, parts, skipped, fixture_tables, depth + 1);
            }
        }
    }

    if (const auto * tables = ast->as<ASTTablesInSelectQuery>())
    {
        const NameSet aliases = getTableExpressionAliases(*tables);
        for (const auto & child : ast->children)
            collectReadParts(child, context, parts, skipped, fixture_tables, depth, aliases);
        return;
    }

    for (const auto & child : ast->children)
        collectReadParts(child, context, parts, skipped, fixture_tables, depth, from_aliases);
}

/// The column types of the result of `sql`, asked for by `OracleCompare::equalUpToZeroSign` only when the rows differ.
OracleCompare::ColumnTypesProvider columnTypesOf(const String & sql, const ContextMutablePtr & context)
{
    return [sql, context] { return OracleExec::resultColumnTypes(sql, context); };
}

/// The name of an oracle in `ast_fuzzer_oracles`: its profile event without the `ASTFuzzerOracle` prefix and the `Checks` suffix.
String oracleSettingName(ProfileEvents::Event event)
{
    std::string_view name = ProfileEvents::getName(event);
    constexpr std::string_view prefix = "ASTFuzzerOracle";
    constexpr std::string_view suffix = "Checks";
    if (name.starts_with(prefix))
        name.remove_prefix(prefix.size());
    if (name.ends_with(suffix))
        name.remove_suffix(suffix.size());
    return String(name);
}

/// The trimmed items of a comma-separated list.
Strings splitByComma(const String & list)
{
    Strings items;
    size_t start = 0;
    while (start <= list.size())
    {
        size_t end = list.find(',', start);
        if (end == String::npos)
            end = list.size();
        std::string_view item(list.data() + start, end - start);
        while (!item.empty() && item.front() == ' ')
            item.remove_prefix(1);
        while (!item.empty() && item.back() == ' ')
            item.remove_suffix(1);
        items.emplace_back(item);
        start = end + 1;
    }
    return items;
}

/// Errors with which a broken codec fails a write or a read of its data. Any other error (a missing
/// grant, a limit, a setting, a cancelled query, an exhausted resource) says nothing about the codec.
bool isPossibleCodecFailure(int code)
{
    return code == ErrorCodes::CANNOT_COMPRESS || code == ErrorCodes::CANNOT_DECOMPRESS
        || code == ErrorCodes::CORRUPTED_DATA || code == ErrorCodes::CHECKSUM_DOESNT_MATCH
        || code == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF || code == ErrorCodes::CANNOT_READ_ALL_DATA
        || code == ErrorCodes::LOGICAL_ERROR;
}

/// Safer replacement for `GetAggregatesVisitor` when scanning fuzzer-mutated
/// ASTs. The default visitor calls `node.getColumnName()` for deduplication,
/// which recursively invokes `appendColumnName` on every child. Some AST node
/// types (e.g. ones produced by certain fuzz mutations) do not implement
/// `appendColumnNameImpl` and the default base `IAST::appendColumnName`
/// throws `LOGICAL_ERROR`. In sanitizer / debug builds, a `LOGICAL_ERROR`
/// triggers `abortOnFailedAssertion` from inside the `Exception` constructor
/// — before any catch block runs — and the server is killed.
///
/// We only need the list of aggregate / window function nodes, not their
/// canonical column names, so do a direct tree walk that mirrors
/// `GetAggregatesMatcher::needChildVisit` but never calls `getColumnName`.
struct SafeAggregateScan
{
    ASTs aggregates;
    ASTs window_functions;
};

void scanAggregatesSafe(const ASTPtr & ast, SafeAggregateScan & out)
{
    if (!ast)
        return;
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>())
        return; /// Don't descend into nested subqueries — they're not part of *this* SELECT's aggregates.

    if (const auto * func = ast->as<ASTFunction>())
    {
        /// Match `GetAggregatesMatcher::isAggregateFunction` semantics: a window
        /// function does not count as an aggregate even if its underlying function
        /// has an aggregate name.
        if (!func->isWindowFunction() && AggregateUtils::isAggregateFunction(*func))
        {
            out.aggregates.push_back(ast);
            return; /// Don't recurse into the aggregate's own arguments.
        }
        if (func->isWindowFunction())
            out.window_functions.push_back(ast);
    }

    /// `SELECT * APPLY any` (or `APPLY x -> any(x)`) aggregates every expanded
    /// column, but the aggregate is not an `ASTFunction` in the AST: the
    /// transformer keeps a bare function name (or a lambda, which is not a call
    /// of an aggregate function). Missing it routes an aggregating query into the non-aggregate
    /// oracles, where a partition over an empty WHERE still yields the one row
    /// every aggregate returns on no input — a false mismatch. Record the
    /// transformer itself as an aggregate: `hasAggregates` then reports it, and
    /// `checkTLPAggregate` rejects it because it is not a rewritable function.
    if (const auto * apply = ast->as<ASTColumnsApplyTransformer>())
    {
        SafeAggregateScan member_scan;
        forEachChild(ast, [&](const ASTPtr & child) { scanAggregatesSafe(child, member_scan); });
        if (!member_scan.aggregates.empty()
            || (!apply->func_name.empty() && AggregateFunctionFactory::instance().isAggregateFunctionName(apply->func_name)))
        {
            out.aggregates.push_back(ast);
        }
        out.window_functions.insert(
            out.window_functions.end(), member_scan.window_functions.begin(), member_scan.window_functions.end());
        return;
    }

    forEachChild(ast, [&](const ASTPtr & child) { scanAggregatesSafe(child, out); });
}

/// The SELECT list may reference any `WITH` alias, so its aggregates and window functions count as the query's.
SafeAggregateScan scanSelectListAndWith(const ASTSelectQuery & select)
{
    SafeAggregateScan data;
    scanAggregatesSafe(select.with(), data);
    scanAggregatesSafe(select.select(), data);
    return data;
}

}


const ASTSelectQuery * QueryOracleChecker::extractSimpleSelect(const ASTPtr & ast)
{
    if (const auto * select = ast->as<ASTSelectQuery>())
        return select;

    if (const auto * union_query = ast->as<ASTSelectWithUnionQuery>())
    {
        if (union_query->list_of_selects && union_query->list_of_selects->children.size() == 1)
            return union_query->list_of_selects->children[0]->as<ASTSelectQuery>();
    }

    return nullptr;
}


bool QueryOracleChecker::isSafeForOracle(const ASTSelectQuery & select, GateRelax relax)
{
    /// The standard structural gate. Each rejection clause below can be individually relaxed by a
    /// GateRelax bit; an oracle that sets a bit takes ownership of the soundness obligation that
    /// clause was protecting. The default (GateRelax::None) enables every clause — identical to the
    /// historical single-argument gate, so all existing callers are unchanged.

    /// Regular JOINs (INNER, LEFT, RIGHT, FULL, CROSS) are safe — the FROM clause stays identical
    /// across all TLP partitions, only WHERE changes. The ARRAY JOIN clause multiplies rows
    /// (relaxable, task 04); PASTE JOIN and the `arrayJoin()` *function* in this query's own scope
    /// are always unsafe: they multiply/zip rows, breaking `count(Q) == countIf(WHERE)` (NoREC) and
    /// the partitioned-vs-whole-table row-count equality the TLP oracles depend on. A nested query
    /// keeps its `arrayJoin` to itself, so it does not disturb these invariants.
    if (!hasRelax(relax, GateRelax::AllowArrayJoinClause) && hasArrayJoin(select))
        return false;
    if (hasPasteJoin(select) || expressionContainsArrayJoin(select))
        return false;
    /// `system.*` / `INFORMATION_SCHEMA.*` views are non-deterministic.
    if (referencesNonDeterministicDatabase(select))
        return false;
    if (!hasRelax(relax, GateRelax::AllowDistinct) && select.distinct)
        return false;
    /// LIMIT / LIMIT BY / bare OFFSET are order-sensitive: `stripOrderAndLimit` deletes them for the
    /// reference/rewrite runs, so a rewrite that changes rows only inside the skipped prefix would
    /// raise a false mismatch. Reject at the gate rather than silently deleting them (relaxable for
    /// identical-text-both-sides oracles that keep the LIMIT on both runs).
    if (!hasRelax(relax, GateRelax::AllowLimit) && (select.limitLength() || select.limitBy() || select.limitOffset()))
        return false;
    /// A `LIMIT AFTER`/`UNTIL` range selects rows by their position in the ordered result, so it is
    /// order-sensitive in the same way as `LIMIT` (relaxable together with it).
    if (!hasRelax(relax, GateRelax::AllowLimit) && (select.limitAfter() || select.limitUntil()))
        return false;
    /// PREWHERE can interact unpredictably with WHERE partitioning (suspicious type coercions that
    /// succeed in some contexts but fail in others) — relaxable.
    if (!hasRelax(relax, GateRelax::AllowPrewhere) && select.prewhere())
        return false;
    if (select.qualify())
        return false;
    if (!select.tables())
        return false;
    if (!hasRelax(relax, GateRelax::AllowGroupingModifiers)
        && (select.group_by_with_rollup || select.group_by_with_cube
            || select.group_by_with_totals || select.group_by_with_grouping_sets))
        return false;
    /// `GROUP BY ALL` sets `select.group_by_all` but leaves `select.groupBy()` empty, so the
    /// per-oracle grouping guards (which test `select.groupBy()`) do not recognise it and a grouping
    /// query slips into the non-grouping paths, duplicating groups across the UNION ALL partitions —
    /// a false mismatch. Gated with the same bit as the other grouping modifiers.
    if (!hasRelax(relax, GateRelax::AllowGroupingModifiers) && select.group_by_all)
        return false;

    /// Window functions are never safe for oracle testing (relaxable for task 03's ordered-window
    /// oracle, which applies its own allowlist on top). The SELECT list may reference a `WITH` alias.
    if (!hasRelax(relax, GateRelax::AllowWindow) && !scanSelectListAndWith(select).window_functions.empty())
        return false;

    return true;
}


bool QueryOracleChecker::hasAggregates(const ASTSelectQuery & select)
{
    return !scanSelectListAndWith(select).aggregates.empty();
}


bool QueryOracleChecker::hasNonDeterministicFunctions(const ASTPtr & ast, const ContextPtr & context)
{
    return hasNonDeterministicFunctionsImpl(ast, context);
}


void QueryOracleChecker::stripOrderAndLimit(ASTSelectQuery & select)
{
    select.setExpression(ASTSelectQuery::Expression::ORDER_BY, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_BY, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_BY_OFFSET, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_AFTER, {});
    select.setExpression(ASTSelectQuery::Expression::LIMIT_UNTIL, {});
    select.setExpression(ASTSelectQuery::Expression::INTERPOLATE, {});
    select.setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    select.order_by_all = false;
    select.limit_with_ties = false;
    select.limit_by_all = false;
    select.limit_after_all = false;
}


std::pair<ASTPtr, ASTPtr> QueryOracleChecker::buildTLPReferenceAndPartitions(
    const ASTSelectQuery & select,
    ASTSelectQuery::Expression clause,
    const ASTPtr & predicate,
    SelectUnionMode union_mode,
    const std::function<void(const ASTPtr &)> & transform)
{
    /// Strip (and transform) once on a shared base, then derive the reference
    /// and every partition from it, so all four queries are adjusted identically.
    auto base_ast = select.clone();
    stripOrderAndLimit(base_ast->as<ASTSelectQuery &>());
    if (transform)
        transform(base_ast);

    auto ref_ast = base_ast->clone();
    ref_ast->as<ASTSelectQuery &>().setExpression(clause, {});

    auto make_partition = [&](ASTPtr partition_predicate)
    {
        auto clone_ast = base_ast->clone();
        if (partition_predicate)
            clone_ast->as<ASTSelectQuery &>().setExpression(clause, std::move(partition_predicate));
        return clone_ast;
    };

    auto list = make_intrusive<ASTExpressionList>();
    list->children.push_back(make_partition(nullptr)); /// The original predicate, kept as-is.
    list->children.push_back(make_partition(makeASTFunction("not", predicate->clone())));
    list->children.push_back(make_partition(makeASTFunction("isNull", predicate->clone())));

    auto union_query = make_intrusive<ASTSelectWithUnionQuery>();
    union_query->union_mode = union_mode;
    union_query->is_normalized = true;
    union_query->list_of_selects = list;
    union_query->children.push_back(list);

    return {std::move(ref_ast), ASTPtr(std::move(union_query))};
}


String QueryOracleChecker::formatAST(const ASTPtr & ast)
{
    WriteBufferFromOwnString buf;
    ast->format(buf, IAST::FormatSettings(/*one_line=*/true));
    return buf.str();
}


/// The execution + shaping implementations now live in QueryOracles/OracleExec. These remain as
/// thin forwarders so the existing check* methods keep their current call sites; new oracles use
/// OracleExec directly.

std::optional<std::vector<String>>
QueryOracleChecker::executeAndCollectSortedRows(const String & query, const ContextMutablePtr & context)
{
    return OracleExec::executeRows(query, context, ResultShape::SortedBag);
}


Field QueryOracleChecker::executeScalar(const String & query, const ContextMutablePtr & context)
{
    return OracleExec::executeScalar(query, context).value_or(Field());
}


std::optional<std::vector<String>>
QueryOracleChecker::executeAndCollectSortedUniqueRows(const String & query, const ContextMutablePtr & context)
{
    return OracleExec::executeRows(query, context, ResultShape::SortedSet);
}


std::optional<std::vector<String>>
QueryOracleChecker::executeWithSettings(
    const String & query, const ContextMutablePtr & context,
    const std::vector<std::pair<String, Field>> & settings)
{
    return OracleExec::executeRows(query, context, ResultShape::SortedBag, settings);
}


void QueryOracleChecker::recordReadParts(const String & query, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    ParserQuery parser(query.data() + query.size());
    const ASTPtr ast = parseQuery(
        parser, query, settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

    ASTPtr read_ast = expandWithElements(ast, context);
    Strings parts;
    collectReadParts(read_ast, context, parts, fixture_tables, &fixture_tables);
    read_parts.emplace_back(std::move(read_ast), std::move(parts));
}


bool QueryOracleChecker::readPartsChanged(const ContextPtr & context) const
{
    for (const auto & [read_ast, parts_before] : read_parts)
    {
        Strings parts;
        collectReadParts(read_ast, context, parts, fixture_tables, nullptr);
        if (parts != parts_before)
            return true;
    }
    return false;
}


bool QueryOracleChecker::checkTLPWhere(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    if (!select.where())
        return false;

    if (!isSafeForOracle(select))
        return false;

    /// TLP WHERE requires no aggregates, no GROUP BY, no HAVING.
    /// GROUP BY produces independent groups per partition — UNION ALL duplicates them.
    /// (GROUP BY with aggregates is handled by TLP Aggregate via State/Merge.)
    if (hasAggregates(select) || select.groupBy() || select.having())
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;

    ASTPtr predicate = select.where()->clone();

    /// Reference: the original query without WHERE (and without ORDER BY/LIMIT);
    /// JOINs, GROUP BY, and other clauses are preserved. Partitioned: the
    /// UNION ALL of `WHERE p` / `WHERE NOT p` / `WHERE isNull(p)`.
    auto [ref_ast, union_ast] = buildTLPReferenceAndPartitions(
        select, ASTSelectQuery::Expression::WHERE, predicate, SelectUnionMode::UNION_ALL);

    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;
    String union_sql = formatAST(union_ast);
    if (union_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    LOG_TRACE(logger, "TLP WHERE oracle: reference query: {}", ref_sql);
    LOG_TRACE(logger, "TLP WHERE oracle: partitioned query: {}", union_sql);

    /// Execute both and collect sorted rows for full content comparison.
    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto part_rows_opt = executeAndCollectSortedRows(union_sql, context);
    if (!ref_rows_opt || !part_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip rather than false-pass on truncation.
    auto & ref_rows = *ref_rows_opt;
    auto & part_rows = *part_rows_opt;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, part_rows, columnTypesOf(ref_sql, context)))
    {

        String message = fmt::format(
            "TLP WHERE oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Partitioned query ({} rows): {}\n",
            ref_rows.size(), ref_sql,
            part_rows.size(), union_sql);

        /// Show first few differing rows for diagnostics.
        size_t max_diff = 5;
        size_t shown = 0;
        size_t ri = 0;
        size_t pi = 0;
        while ((ri < ref_rows.size() || pi < part_rows.size()) && shown < max_diff)
        {
            if (ri < ref_rows.size() && (pi >= part_rows.size() || ref_rows[ri] < part_rows[pi]))
            {
                message += fmt::format("  Only in reference: {}\n", ref_rows[ri]);
                ++ri;
                ++shown;
            }
            else if (pi < part_rows.size() && (ri >= ref_rows.size() || part_rows[pi] < ref_rows[ri]))
            {
                message += fmt::format("  Only in partitioned: {}\n", part_rows[pi]);
                ++pi;
                ++shown;
            }
            else
            {
                ++ri;
                ++pi;
            }
        }

        raiseOracleMismatch(fmt::format("{}", message), context);
    }

    LOG_TRACE(logger, "TLP WHERE oracle passed ({} rows)", ref_rows.size());
    return true;
}


bool QueryOracleChecker::checkNoREC(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    if (!select.where())
        return false;

    if (!isSafeForOracle(select))
        return false;

    /// NoREC requires no aggregates, no GROUP BY, no HAVING
    /// (its count comparison is per-query, not per-group).
    if (hasAggregates(select) || select.groupBy() || select.having())
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;

    /// The `countIf` rewrite drops the SELECT list. If the predicate
    /// references an alias defined there (the fuzzer produces e.g.
    /// `SELECT indexOf([1025 AS x, ...], ...) ... WHERE x = 1`), the
    /// reference silently rebinds to the table column in the rewritten
    /// query — different semantics, false mismatch.
    {
        std::unordered_set<String> select_aliases;
        collectAliases(select.select(), select_aliases);
        if (!select_aliases.empty() && referencesAnyAlias(select.where(), select_aliases, context->getQueryParameters()))
            return false;
    }

    /// The rewrite also drops the WITH clause; an alias defined there can be
    /// referenced by the predicate even invisibly (through `*` expansion), so
    /// any WITH disqualifies the rewrite.
    if (select.with())
        return false;

    ASTPtr predicate = select.where()->clone();

    /// Optimized: SELECT count() FROM (<original_with_where>)
    auto opt_ast = select.clone();
    auto & opt_select = opt_ast->as<ASTSelectQuery &>();
    stripOrderAndLimit(opt_select);
    String opt_inner_sql = formatAST(opt_ast);

    String opt_sql = fmt::format("SELECT count() FROM ({})", opt_inner_sql);
    if (opt_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Unoptimized: SELECT countIf(<cond>) FROM (<original_without_where>)
    auto unopt_ast = select.clone();
    auto & unopt_select = unopt_ast->as<ASTSelectQuery &>();
    unopt_select.setExpression(ASTSelectQuery::Expression::WHERE, {});
    stripOrderAndLimit(unopt_select);

    /// Replace SELECT list with countIf(<predicate>)
    auto count_if = makeASTFunction("countIf", predicate->clone());
    auto new_select_list = make_intrusive<ASTExpressionList>();
    new_select_list->children.push_back(std::move(count_if));
    unopt_select.setExpression(ASTSelectQuery::Expression::SELECT, std::move(new_select_list));

    String unopt_sql = formatAST(unopt_ast);
    if (unopt_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    LOG_TRACE(logger, "NoREC oracle: optimized query: {}", opt_sql);
    LOG_TRACE(logger, "NoREC oracle: unoptimized query: {}", unopt_sql);

    Field opt_count = executeScalar(opt_sql, context);
    Field unopt_count = executeScalar(unopt_sql, context);

    if (opt_count != unopt_count)
    {

        raiseOracleMismatch(fmt::format(
            "NoREC oracle mismatch!\n"
            "Optimized query (count={}): {}\n"
            "Unoptimized query (count={}): {}",
            opt_count, opt_sql,
            unopt_count, unopt_sql), context);
    }

    LOG_TRACE(logger, "NoREC oracle passed (count={})", opt_count);
    return true;
}


bool QueryOracleChecker::checkTLPDistinct(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// TLP DISTINCT: for queries with DISTINCT, use UNION (not UNION ALL) to deduplicate partitions.
    /// Reference: SELECT DISTINCT ... FROM t (no WHERE)
    /// Partitioned: SELECT DISTINCT ... WHERE p UNION SELECT DISTINCT ... WHERE NOT p UNION SELECT DISTINCT ... WHERE isNull(p)
    if (!select.where())
        return false;

    /// This oracle specifically requires DISTINCT and no GROUP BY/aggregates.
    if (!select.distinct)
        return false;

    /// Use the common safety checks but skip the distinct check (we want it).
    /// The `arrayJoin(...)` *function* multiplies rows just like the ARRAY JOIN
    /// clause; partitioning by WHERE then breaks the row-count invariant the
    /// oracle relies on. `isSafeForOracle` rejects both — mirror that here.
    if (hasArrayJoin(select) || hasPasteJoin(select) || expressionContainsArrayJoin(select))
        return false;
    if (select.limitLength() || select.limitBy() || select.limitOffset() || select.limitAfter() || select.limitUntil()
        || select.prewhere() || select.qualify())
        return false;
    if (!select.tables())
        return false;
    if (select.group_by_with_rollup || select.group_by_with_cube
        || select.group_by_with_totals || select.group_by_with_grouping_sets)
        return false;
    if (hasAggregates(select) || select.groupBy() || select.having())
        return false;

    /// Window functions are never safe for oracle testing.
    if (!scanSelectListAndWith(select).window_functions.empty())
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;

    ASTPtr predicate = select.where()->clone();

    /// Reference: remove WHERE, keep DISTINCT. Partitioned: UNION DISTINCT
    /// (not UNION ALL) of the three partitions, to deduplicate across them.
    auto [ref_ast, union_ast] = buildTLPReferenceAndPartitions(
        select, ASTSelectQuery::Expression::WHERE, predicate, SelectUnionMode::UNION_DISTINCT);

    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;
    String union_sql = formatAST(union_ast);
    if (union_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "TLP DISTINCT oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "TLP DISTINCT oracle: partitioned: {}", union_sql);

    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto part_rows_opt = executeAndCollectSortedRows(union_sql, context);
    if (!ref_rows_opt || !part_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & part_rows = *part_rows_opt;

    /// DISTINCT keeps the first of the rows of one value, and so may each partition: `-0` or `0`.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, part_rows, columnTypesOf(ref_sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "TLP DISTINCT oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Partitioned query ({} rows): {}",
            ref_rows.size(), ref_sql,
            part_rows.size(), union_sql), context);
    }

    LOG_TRACE(logger, "TLP DISTINCT oracle passed ({} rows)", ref_rows.size());
    return true;
}


bool QueryOracleChecker::checkTLPGroupBy(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// TLP GROUP BY: for queries with GROUP BY and no aggregates in SELECT,
    /// the SELECT list equals the GROUP BY columns (like DISTINCT).
    /// We deduplicate both sides and compare as sets.
    if (!select.where())
        return false;
    if (!select.groupBy())
        return false;
    if (hasAggregates(select) || select.having())
        return false;

    if (!isSafeForOracle(select))
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;

    /// A non-injective projection (e.g. `SELECT g % 2 ... GROUP BY g`) can
    /// render two distinct groups to the same output row; the dedupe on the
    /// partitioned side would then hide a dropped group, masking a real
    /// wrong-result regression. Earlier this oracle simply rejected any query
    /// whose SELECT list didn't equal the GROUP BY list by tree hash, but that
    /// starves it almost completely (fuzzed SELECT lists nearly never match).
    /// Instead, append the GROUP BY expressions themselves to the SELECT list
    /// of every clone (reference and all three partitions identically): the
    /// projection becomes injective per group, so dropped or duplicated groups
    /// stay visible, while the original SELECT expressions — the server already
    /// validated they are functions of the group keys — remain checked too.
    const auto append_group_keys = [](const ASTPtr & query_ast)
    {
        auto & sel = query_ast->as<ASTSelectQuery &>();
        for (const auto & g : sel.groupBy()->children)
            sel.select()->children.push_back(g->clone());
    };

    ASTPtr predicate = select.where()->clone();

    /// Reference: remove WHERE, keep GROUP BY. The `append_group_keys`
    /// transform runs once on the shared base, so the reference and all
    /// three partitions get the group keys appended identically.
    auto [ref_ast, union_ast] = buildTLPReferenceAndPartitions(
        select, ASTSelectQuery::Expression::WHERE, predicate, SelectUnionMode::UNION_ALL, append_group_keys);

    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;
    String union_sql = formatAST(union_ast);
    if (union_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "TLP GROUP BY oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "TLP GROUP BY oracle: partitioned: {}", union_sql);

    /// Compare as sets — deduplicate both sides since each partition produces its own groups.
    auto ref_rows_opt = executeAndCollectSortedUniqueRows(ref_sql, context);
    auto part_rows_opt = executeAndCollectSortedUniqueRows(union_sql, context);
    if (!ref_rows_opt || !part_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & part_rows = *part_rows_opt;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, part_rows, columnTypesOf(ref_sql, context), ResultShape::SortedSet))
    {
        raiseOracleMismatch(fmt::format(
            "TLP GROUP BY oracle mismatch!\n"
            "Reference query ({} unique rows): {}\n"
            "Partitioned query ({} unique rows): {}",
            ref_rows.size(), ref_sql,
            part_rows.size(), union_sql), context);
    }

    LOG_TRACE(logger, "TLP GROUP BY oracle passed ({} unique rows)", ref_rows.size());
    return true;
}


bool QueryOracleChecker::checkTLPHaving(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// TLP HAVING: for queries with GROUP BY and HAVING, partition on HAVING instead of WHERE.
    /// Reference: SELECT ... GROUP BY g (no HAVING)
    /// Partitioned: SELECT ... GROUP BY g HAVING p UNION ALL ... HAVING NOT p UNION ALL ... HAVING isNull(p)
    /// Compare as sets (deduplicated) since each partition independently groups.
    if (!select.having())
        return false;
    if (!select.groupBy())
        return false;

    if (!isSafeForOracle(select))
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.having(), context->getQueryParameters()))
        return false;

    ASTPtr having_pred = select.having()->clone();

    /// Reference: remove HAVING, keep GROUP BY and everything else.
    /// Partitioned: partition on HAVING instead of WHERE.
    auto [ref_ast, union_ast] = buildTLPReferenceAndPartitions(
        select, ASTSelectQuery::Expression::HAVING, having_pred, SelectUnionMode::UNION_ALL);

    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;
    String union_sql = formatAST(union_ast);
    if (union_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "TLP HAVING oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "TLP HAVING oracle: partitioned: {}", union_sql);

    /// Compare as a bag — TLP HAVING partitions complete groups by the
    /// HAVING predicate, so the three branches are disjoint at the group
    /// level and `UNION ALL` preserves bag multiplicity. Deduplicating
    /// would let a wrong result pass when different groups produce
    /// identical output rows (e.g. `SELECT count() FROM t GROUP BY g
    /// HAVING count() > 0` returning `{10, 10}` — if the partitioned
    /// rewrite drops one group, both sides become `{10}` after dedupe).
    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto part_rows_opt = executeAndCollectSortedRows(union_sql, context);
    if (!ref_rows_opt || !part_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & part_rows = *part_rows_opt;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, part_rows, columnTypesOf(ref_sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "TLP HAVING oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Partitioned query ({} rows): {}",
            ref_rows.size(), ref_sql,
            part_rows.size(), union_sql), context);
    }

    LOG_TRACE(logger, "TLP HAVING oracle passed ({} unique rows)", ref_rows.size());
    return true;
}


bool QueryOracleChecker::checkDQP(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// DQP (Differential Query Plans): run the same query with different optimizer settings.
    /// If results differ, an optimization is producing wrong results.
    /// Probability-gated to limit overhead; DQP is the only oracle that catches
    /// optimizer bugs directly (e.g. the `query_plan_remove_redundant_distinct`
    /// over CUBE/ROLLUP wrong result), so it gets a generous share.
    if (thread_local_rng() % 4 != 0)
        return false;

    /// DQP runs the IDENTICAL query text on both sides (`formatAST(clone)` under default vs one
    /// flipped optimizer setting), so CUBE / ROLLUP / TOTALS / GROUPING SETS cannot change the
    /// relation: the same modifier yields the same rows under any optimizer choice. `check` passes
    /// such a query to DQP and the setting-flip sweep only (`OracleTraits::grouping_modifiers`), and
    /// the relaxed gate here lets it through, which re-opens the aggregate-combinator x GROUP-BY-modifier
    /// space (the historical real-bug recipe) to a differential oracle without a false-positive path.
    /// The TabSeparated result of WITH TOTALS ends with an empty row and the totals row; both sides
    /// carry them into the compared bag.
    if (!isSafeForOracle(select, GateRelax::AllowGroupingModifiers))
        return false;

    /// A window function anywhere (also in a subquery): its ties are numbered in the order a plan emits them.
    if (hasWindowFunctionAnywhere(select.clone()))
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    auto query_ast = select.clone();
    stripOrderAndLimit(query_ast->as<ASTSelectQuery &>());
    String query_sql = formatAST(query_ast);
    if (query_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Execute with default settings.
    auto default_rows_opt = executeAndCollectSortedRows(query_sql, context);
    if (!default_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & default_rows = *default_rows_opt;

    /// Skip empty results — DQP is most valuable for non-empty results.
    if (default_rows.empty())
        return false;

    /// Settings pairs to toggle. Each pair flips an optimizer setting.
    static const std::vector<std::pair<String, Field>> settings_variants[] = {
        {{"optimize_read_in_order", Field(UInt64(0))}},
        {{"optimize_aggregation_in_order", Field(UInt64(0))}},
        {{"optimize_trivial_count_query", Field(false)}},
        {{"optimize_move_to_prewhere", Field(false)}},
        {{"query_plan_remove_redundant_sorting", Field(false)}},
        {{"optimize_rewrite_sum_if_to_count_if", Field(false)}},
        {{"optimize_if_chain_to_multiif", Field(false)}},
        {{"optimize_if_transform_strings_to_enum", Field(false)}},
        {{"optimize_functions_to_subcolumns", Field(false)}},
        {{"optimize_normalize_count_variants", Field(false)}},
        {{"optimize_injective_functions_inside_uniq", Field(false)}},
        {{"optimize_substitute_columns", Field(false)}},
        {{"query_plan_enable_optimizations", Field(false)}},
    };

    /// Pick one random settings variant.
    size_t variant_idx = thread_local_rng() % std::size(settings_variants);
    const auto & settings = settings_variants[variant_idx];

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    String setting_name = settings[0].first;
    LOG_TRACE(logger, "DQP oracle: query: {}, toggling: {}", query_sql, setting_name);

    try
    {
        auto variant_rows_opt = executeWithSettings(query_sql, context, settings);
        if (!variant_rows_opt)
            return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip this oracle run.
        auto & variant_rows = *variant_rows_opt;

        /// Another plan can read the rows in another order, so `min`, `max` or DISTINCT keep another of `-0` and `0`.
        if (!OracleCompare::equalUpToZeroSign(default_rows, variant_rows, columnTypesOf(query_sql, context)))
        {
            raiseOracleMismatch(fmt::format(
                "DQP oracle mismatch! Setting: {}\n"
                "Default ({} rows): {}\n"
                "With {}=off ({} rows): {}",
                setting_name,
                default_rows.size(), query_sql,
                setting_name, variant_rows.size(), query_sql), context);
        }
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::AST_FUZZER_ORACLE_MISMATCH || e.code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            throw;
        /// The variant query might fail with a different error — that's OK.
        LOG_TRACE(logger, "DQP oracle: variant query failed (expected): {}", e.message());
        return false;
    }

    LOG_TRACE(logger, "DQP oracle passed ({} rows, setting: {})", default_rows.size(), setting_name);
    return true;
}


bool QueryOracleChecker::checkTLPAggregate(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    if (!select.where())
        return false;

    if (!isSafeForOracle(select))
        return false;

    if (!hasAggregates(select))
        return false;

    /// Skip queries with HAVING — the TLP transformation cannot push HAVING into
    /// the partitioned inner queries because HAVING filters on aggregate results,
    /// which are only correct after merging all partitions.
    if (select.having())
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;

    /// Collect aggregate functions from the SELECT list.
    SafeAggregateScan agg_data;
    scanAggregatesSafe(select.select(), agg_data);
    if (agg_data.aggregates.empty())
        return false;

    /// Aggregates that are non-associative on floating-point inputs (`sum`,
    /// `avg`, variance/stddev/covariance/correlation, etc.) can legitimately
    /// produce different rounded values between direct evaluation and the
    /// metamorphic `aggState`/`aggMerge` partition-then-combine path, because
    /// `Float32`/`Float64` addition is not associative. Result comparison is
    /// exact row equality, so allowing them yields false oracle mismatches.
    /// We can't see argument types at the AST level, so blanket-reject the
    /// names that are known to be float-sensitive.
    /// Lowercased: aggregate names resolve case-insensitively (AVG == avg), but the
    /// parser preserves the original spelling, so we must lowercase before the lookup
    /// (same as `nonDeterministicFunctionsLower` above). Otherwise `AVG`/`SUM`
    /// bypass this denylist while `AVGState`/`SUMState` still resolve, producing
    /// false State/Merge oracle mismatches on floating-point inputs.
    static const std::unordered_set<String> non_associative_aggregates = {
        "sum", "sumkahan", "sumwithoverflow",
        "avg", "avgweighted",
        "stddevpop", "stddevsamp", "stddevpopstable", "stddevsampstable",
        "varpop", "varsamp", "varpopstable", "varsampstable",
        "covarpop", "covarsamp", "covarpopstable", "covarsampstable",
        "corr", "corrstable",
        "skewpop", "skewsamp",
        "kurtpop", "kurtsamp",
    };

    /// Skip aggregates that already have combinators (e.g. sumIf, countIf,
    /// avgArray, etc.) — appending State to these produces double-combinator
    /// names that may not resolve correctly.
    for (const auto & aggregate_ast : agg_data.aggregates)
    {
        const auto * agg_func = aggregate_ast->as<ASTFunction>();
        if (!agg_func)
            return false;
        const auto & name = agg_func->name;
        const String base_name = stripAggregateCombinators(name);
        if (non_associative_aggregates.contains(Poco::toLower(base_name)))
            return false;
        /// Existing combinators need special argument and State/Merge handling.
        /// Use the shared complete suffix list, rather than duplicating a
        /// partial denylist here.
        if (base_name != name)
            return false;
    }

    /// Every SELECT-list expression must be EITHER an exact aggregate from the
    /// collected list (we'll rewrite it as `aggMerge(_s_N)`) OR a bare GROUP BY
    /// expression (we'll pass it through unchanged). If an aggregate is nested
    /// inside a non-aggregate expression (e.g. `plus(count(), 1)`), the
    /// per-expression rewrite at line ~1069 won't find a top-level match and
    /// the outer query ends up running the aggregate over the UNION ALL of
    /// already-grouped rows, producing wrong results. Reject such queries.
    {
        std::unordered_set<UInt64> aggregate_hashes;
        for (const auto & agg : agg_data.aggregates)
            aggregate_hashes.insert(agg->getTreeHash(/*ignore_aliases=*/true).low64);

        std::unordered_set<UInt64> group_by_hashes;
        if (select.groupBy())
            for (const auto & g : select.groupBy()->children)
                group_by_hashes.insert(g->getTreeHash(/*ignore_aliases=*/true).low64);

        for (const auto & select_expr : select.select()->children)
        {
            UInt64 h = select_expr->getTreeHash(/*ignore_aliases=*/true).low64;
            if (aggregate_hashes.contains(h) || group_by_hashes.contains(h))
                continue;
            return false;
        }
    }

    ASTPtr predicate = select.where()->clone();

    /// Build the reference query: remove WHERE, keep everything else.
    auto ref_ast = select.clone();
    auto & ref_select = ref_ast->as<ASTSelectQuery &>();
    ref_select.setExpression(ASTSelectQuery::Expression::WHERE, {});
    stripOrderAndLimit(ref_select);
    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Build the inner SELECT for partitioned subqueries:
    /// Replace each agg(args) with aggState(args) AS _s_N.
    /// Keep GROUP BY columns in the SELECT list so the outer query can group by them.
    auto inner_ast = select.clone();
    auto & inner_select = inner_ast->as<ASTSelectQuery &>();
    stripOrderAndLimit(inner_select);
    inner_select.setExpression(ASTSelectQuery::Expression::HAVING, {});

    bool has_group_by = inner_select.groupBy() != nullptr;

    /// First pass: assign aliases to each aggregate function.
    /// Build a map from aggregate AST pointer to (state_alias, merge_func).
    std::unordered_map<const IAST *, String> agg_to_alias;
    size_t state_idx = 0;
    for (const auto & aggregate_ast : agg_data.aggregates)
    {
        const auto * agg_func = aggregate_ast->as<ASTFunction>();
        if (!agg_func)
            return false;
        agg_to_alias[agg_func] = fmt::format("_s_{}", state_idx);
        ++state_idx;
    }

    /// Build inner SELECT list: GROUP BY columns first (needed for outer GROUP BY),
    /// then aggState(args) AS _s_N for each aggregate.
    auto new_inner_select_list = make_intrusive<ASTExpressionList>();
    /// Alias each inner GROUP BY key as `_g_N`. A computed key such as
    /// `toUInt8(v % 2)` only resolves inside the subquery; the outer query runs
    /// over `FROM (<union>)` where `v` no longer exists, so re-emitting the raw
    /// key expression in the outer SELECT / GROUP BY throws `UNKNOWN_IDENTIFIER`
    /// and silently drops grouped-aggregate cases with computed keys. Project
    /// the key under a stable alias and reference that alias from the outside.
    std::unordered_map<UInt64, String> group_key_alias; /// tree-hash -> `_g_N`
    if (has_group_by)
    {
        size_t g_idx = 0;
        for (const auto & group_expr : inner_select.groupBy()->children)
        {
            /// A GROUP BY key that is an asterisk / `COLUMNS(...)` matcher derives
            /// directly from `IAST` and cannot take an alias (`IAST::setAlias`
            /// throws `LOGICAL_ERROR`), and it could not be referenced by a stable
            /// alias from the outer query anyway. Skip the oracle for such queries.
            /// `dynamic_cast`, not `as<...>`: `ASTWithAlias` is a base class and
            /// `IAST::as` is an exact-typeid cast, so `as<ASTWithAlias>()` is false
            /// for every concrete node — it silently disabled this oracle for ALL
            /// grouped queries (caught by 04658_ast_fuzzer_oracle_tlp_aggregate_counter).
            if (!dynamic_cast<const ASTWithAlias *>(group_expr.get()))
                return false;
            String g_alias = fmt::format("_g_{}", g_idx);
            ++g_idx;
            group_key_alias[group_expr->getTreeHash(/*ignore_aliases=*/true).low64] = g_alias;
            auto g_clone = group_expr->clone();
            g_clone->setAlias(g_alias);
            new_inner_select_list->children.push_back(std::move(g_clone));
        }
    }
    for (const auto & aggregate_ast : agg_data.aggregates)
    {
        const auto * agg_func = aggregate_ast->as<ASTFunction>();
        String alias = agg_to_alias[agg_func];

        auto state_func_ast = agg_func->clone();
        auto & state_func = state_func_ast->as<ASTFunction &>();
        state_func.name = agg_func->name + "State";
        state_func.setAlias(alias);
        new_inner_select_list->children.push_back(std::move(state_func_ast));
    }

    /// Build the outer SELECT list preserving original column order.
    /// Walk the original SELECT list: for each expression, check if it's an
    /// aggregate (replace with aggMerge) or a non-aggregate (pass through).
    auto outer_select_list = make_intrusive<ASTExpressionList>();
    for (const auto & select_expr : select.select()->children)
    {
        /// Check if this expression is one of the collected aggregates.
        bool is_aggregate = false;
        for (const auto & aggregate_ast : agg_data.aggregates)
        {
            if (select_expr.get() == aggregate_ast.get()
                || select_expr->getTreeHash(/*ignore_aliases=*/true) == aggregate_ast->getTreeHash(/*ignore_aliases=*/true))
            {
                const auto * agg_func = aggregate_ast->as<ASTFunction>();
                String alias = agg_to_alias[agg_func];
                auto merge_func = makeASTFunction(agg_func->name + "Merge", make_intrusive<ASTIdentifier>(alias));
                /// A `-Merge` function takes its parameters from its own call, not from the state.
                if (agg_func->parameters)
                {
                    /// The outer query reads other columns, where an identifier or an asterisk means something else.
                    if (!isScopeFreeExpression(agg_func->parameters))
                        return false;
                    merge_func->parameters = agg_func->parameters->clone();
                    merge_func->children.push_back(merge_func->parameters);
                }
                outer_select_list->children.push_back(std::move(merge_func));
                is_aggregate = true;
                break;
            }
        }
        if (!is_aggregate)
        {
            /// Non-aggregate select items are GROUP BY keys (guaranteed by the
            /// gate above). Reference the inner `_g_N` alias, not the raw key
            /// expression, which does not resolve outside the subquery.
            auto it = group_key_alias.find(select_expr->getTreeHash(/*ignore_aliases=*/true).low64);
            if (it != group_key_alias.end())
                outer_select_list->children.push_back(make_intrusive<ASTIdentifier>(it->second));
            else
                outer_select_list->children.push_back(select_expr->clone());
        }
    }

    inner_select.setExpression(ASTSelectQuery::Expression::SELECT, std::move(new_inner_select_list));

    /// Build three partitioned inner queries.
    auto inner1 = inner_ast->clone();
    /// inner1 keeps the original WHERE

    auto inner2 = inner_ast->clone();
    inner2->as<ASTSelectQuery &>().setExpression(
        ASTSelectQuery::Expression::WHERE, makeASTFunction("not", predicate->clone()));

    auto inner3 = inner_ast->clone();
    inner3->as<ASTSelectQuery &>().setExpression(
        ASTSelectQuery::Expression::WHERE, makeASTFunction("isNull", predicate->clone()));

    /// Build UNION ALL.
    auto union_list = make_intrusive<ASTExpressionList>();
    union_list->children.push_back(inner1);
    union_list->children.push_back(inner2);
    union_list->children.push_back(inner3);

    auto union_query = make_intrusive<ASTSelectWithUnionQuery>();
    union_query->union_mode = SelectUnionMode::UNION_ALL;
    union_query->is_normalized = true;
    union_query->list_of_selects = union_list;
    union_query->children.push_back(union_list);

    /// Build the outer query: SELECT aggMerge(_s_N), ... FROM (UNION ALL) [GROUP BY g]
    String union_sql = formatAST(ASTPtr(union_query));

    /// Build outer query as string — easier than AST construction for a subquery FROM.
    String outer_select_str;
    {
        WriteBufferFromOwnString buf;
        outer_select_list->format(buf, IAST::FormatSettings(/*one_line=*/true));
        outer_select_str = buf.str();
    }

    String group_by_str;
    if (has_group_by)
    {
        /// Group by the inner `_g_N` aliases (see the aliasing above), not the raw
        /// key expressions — those reference columns that exist only inside the
        /// subquery.
        String keys;
        for (size_t i = 0; i < inner_select.groupBy()->children.size(); ++i)
            keys += (i ? ", " : "") + fmt::format("_g_{}", i);
        group_by_str = fmt::format(" GROUP BY {}", keys);
    }

    String metamorphic_sql = fmt::format(
        "SELECT {} FROM ({}){}",
        outer_select_str, union_sql, group_by_str);

    if (metamorphic_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    /// The dedicated per-oracle counter (`ASTFuzzerOracleTLPAggregateChecks`, and one
    /// per oracle) is incremented uniformly by the OracleRegistry adapter when this
    /// method returns true — see OracleRegistry.cpp. A test can prove this specific
    /// oracle path ran because with `ast_fuzzer_runs > 0` a mutation may lose the
    /// aggregate shape, so a plain "query succeeded" assertion proves nothing.

    LOG_TRACE(logger, "TLP Aggregate oracle: reference query: {}", ref_sql);
    LOG_TRACE(logger, "TLP Aggregate oracle: metamorphic query: {}", metamorphic_sql);

    /// Compare full sorted row content. The State/Merge path should produce
    /// identical results for deterministic aggregates (which we already filter for).
    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto meta_rows_opt = executeAndCollectSortedRows(metamorphic_sql, context);
    if (!ref_rows_opt || !meta_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & meta_rows = *meta_rows_opt;

    /// `min` and `max` keep the first of `-0` and `0`, which differs between the partitions and the whole.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, meta_rows, columnTypesOf(ref_sql, context)))
    {

        raiseOracleMismatch(fmt::format(
            "TLP Aggregate oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Metamorphic query ({} rows): {}",
            ref_rows.size(), ref_sql,
            meta_rows.size(), metamorphic_sql), context);
    }

    LOG_TRACE(logger, "TLP Aggregate oracle passed ({} rows, {} aggregates)", ref_rows.size(), state_idx);
    return true;
}


bool QueryOracleChecker::checkIdentityWhere(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// Metamorphic identity oracle.
    /// Verifies that equivalent WHERE predicates produce identical results.
    ///
    /// This works for any SELECT with WHERE — even queries with LIMIT, DISTINCT,
    /// GROUP BY, HAVING, or aggregates. We don't change query structure, only
    /// rewrite the WHERE predicate in a provably-equivalent way.
    ///
    /// Requires ORDER BY for deterministic comparison when query has LIMIT, since
    /// LIMIT is order-dependent. Otherwise sorts results for set comparison.

    if (!select.where())
        return false;
    if (!select.tables())
        return false;

    /// PREWHERE + WHERE interactions produce false positives due to type coercions
    /// that behave differently under fuzzer-relaxed settings.
    if (select.prewhere())
        return false;

    /// WITH CUBE/ROLLUP/GROUPING SETS combined with WHERE predicate rewriting
    /// can produce false positives due to interactions with correlated subqueries
    /// and the multi-way grouping.
    if (select.group_by_with_rollup || select.group_by_with_cube
        || select.group_by_with_totals || select.group_by_with_grouping_sets)
        return false;

    /// ARRAY JOIN / PASTE JOIN are safe here because we don't change structure.
    /// But window functions and non-deterministic results aren't reproducible.
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    /// `hasNonDeterministicFunctions` is name-based and does not filter general
    /// window functions like `row_number()`, `rank()`, `dense_rank()` over a
    /// window without an explicit ORDER BY. Those produce implementation-defined
    /// row numbers; rewriting the WHERE predicate is permitted to reorder rows
    /// seen by the window function, which legitimately changes the assignment.
    /// Use the same gate as `checkSubqueryWrap` (issue #105743).
    if (hasWindowFunctionWithoutOrderByAnywhere(select))
        return false;

    /// LIMIT is unsafe even with ORDER BY: if the sort key is not unique the
    /// engine can legitimately pick different rows among ties for the reference
    /// vs the rewritten predicate, producing a spurious "mismatch". Forbid LIMIT
    /// entirely for Identity WHERE.
    if (select.limitLength())
        return false;
    /// `LIMIT BY` is order-sensitive in the same way: for non-unique ordering
    /// equivalent predicates can legitimately pick different rows among ties.
    if (select.limitBy())
        return false;
    /// A `LIMIT AFTER`/`UNTIL` range selects rows by their position among ordered rows, so ties
    /// make it just as order-sensitive.
    if (select.limitAfter() || select.limitUntil())
        return false;
    /// `OFFSET` (without `LIMIT`) skips a prefix of the result. For non-unique
    /// `ORDER BY` keys, the rewritten WHERE may legitimately reorder tied rows,
    /// so the same `OFFSET` skips a different prefix and the comparison fails
    /// with a spurious mismatch. Same order-tie family as `LIMIT` / `LIMIT BY`.
    if (select.limitOffset())
        return false;

    ASTPtr predicate = select.where()->clone();

    /// Build reference query: original.
    auto ref_ast = select.clone();
    /// Strip any inline `SETTINGS` clause the fuzzed query may carry — otherwise
    /// it overrides the guard rails set by `makeOracleContext` (notably
    /// `max_result_rows`, `max_result_bytes`, `result_overflow_mode`), so the
    /// oracle could compare truncated outputs and surface false mismatches.
    ref_ast->as<ASTSelectQuery &>().setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Variant 1: WHERE NOT(NOT(p)) — tests NOT handling.
    auto v1_ast = select.clone();
    auto & v1 = v1_ast->as<ASTSelectQuery &>();
    v1.setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    v1.setExpression(ASTSelectQuery::Expression::WHERE,
        makeASTFunction("not", makeASTFunction("not", predicate->clone())));
    String v1_sql = formatAST(v1_ast);
    if (v1_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Variant 2: WHERE (p) AND (1) — tests constant-AND folding.
    auto v2_ast = select.clone();
    auto & v2 = v2_ast->as<ASTSelectQuery &>();
    v2.setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    v2.setExpression(ASTSelectQuery::Expression::WHERE,
        makeASTFunction("and", predicate->clone(), make_intrusive<ASTLiteral>(Field(UInt8(1)))));
    String v2_sql = formatAST(v2_ast);
    if (v2_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    /// Variant 3: WHERE (p) OR (0) — tests constant-OR folding.
    auto v3_ast = select.clone();
    auto & v3 = v3_ast->as<ASTSelectQuery &>();
    v3.setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    v3.setExpression(ASTSelectQuery::Expression::WHERE,
        makeASTFunction("or", predicate->clone(), make_intrusive<ASTLiteral>(Field(UInt8(0)))));
    String v3_sql = formatAST(v3_ast);
    if (v3_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    LOG_TRACE(logger, "Identity WHERE oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "Identity WHERE oracle: variant NOT(NOT): {}", v1_sql);
    LOG_TRACE(logger, "Identity WHERE oracle: variant AND 1: {}", v2_sql);
    LOG_TRACE(logger, "Identity WHERE oracle: variant OR 0: {}", v3_sql);

    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto v1_rows_opt = executeAndCollectSortedRows(v1_sql, context);
    auto v2_rows_opt = executeAndCollectSortedRows(v2_sql, context);
    auto v3_rows_opt = executeAndCollectSortedRows(v3_sql, context);
    if (!ref_rows_opt || !v1_rows_opt || !v2_rows_opt || !v3_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & v1_rows = *v1_rows_opt;
    auto & v2_rows = *v2_rows_opt;
    auto & v3_rows = *v3_rows_opt;

    auto check_variant = [&](const String & name, const String & sql, const std::vector<String> & rows)
    {
        /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
        if (!OracleCompare::equalUpToZeroSign(ref_rows, rows, columnTypesOf(ref_sql, context)))
        {
            raiseOracleMismatch(fmt::format(
                "Identity WHERE ({}) oracle mismatch!\n"
                "Reference query ({} rows): {}\n"
                "Variant query ({} rows): {}",
                name, ref_rows.size(), ref_sql, rows.size(), sql), context);
        }
    };

    check_variant("NOT(NOT p)", v1_sql, v1_rows);
    check_variant("p AND 1", v2_sql, v2_rows);
    check_variant("p OR 0", v3_sql, v3_rows);

    LOG_TRACE(logger, "Identity WHERE oracle passed ({} rows, 3 variants)", ref_rows.size());
    return true;
}


bool QueryOracleChecker::checkSubqueryWrap(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// Subquery pushdown oracle.
    /// Verifies that `SELECT ... FROM t WHERE p` equals
    /// `SELECT ... FROM (<original>) ORDER BY ... LIMIT ...` when the outer has no WHERE.
    ///
    /// Simpler formulation: wrap the entire query as a subquery with SELECT * outside.
    /// Result should be identical (stripped to set semantics since ORDER may be lost).

    if (!select.tables())
        return false;
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    /// PREWHERE produces false positives with suspicious type coercions.
    if (select.prewhere())
        return false;

    /// Skip any query with LIMIT / LIMIT BY / OFFSET. The reference clone is
    /// passed through `stripOrderAndLimit` below, so admitting these shapes
    /// would compare the *unbounded* query instead of the top-N / per-key /
    /// offset query that actually succeeded — hiding wrong-result bugs in
    /// LIMIT handling and, worse, comparing different semantics than the seed.
    /// Even LIMIT with ORDER BY is unsafe: on non-unique sort keys the engine
    /// may legitimately pick different rows among ties on each side.
    if (select.limitLength() || select.limitBy() || select.limitOffset() || select.limitAfter() || select.limitUntil())
        return false;

    /// Skip WITH TOTALS / ROLLUP / CUBE / GROUPING SETS — the wrapping changes
    /// which columns are visible in the outer SELECT and the modifier semantics.
    if (select.group_by_with_rollup || select.group_by_with_cube
        || select.group_by_with_totals || select.group_by_with_grouping_sets)
        return false;

    /// `row_number()`/`rank()`/etc. over a window without an explicit ORDER BY
    /// produce implementation-defined row numbers — wrapping the query in
    /// `SELECT * FROM (...)` is permitted to reorder rows seen by the window
    /// function, which legitimately changes the assignment. We can't tell that
    /// apart from a real mismatch without scope resolution. Conservatively
    /// skip any query that contains such a window function (issue #105743).
    if (hasWindowFunctionWithoutOrderByAnywhere(select))
        return false;

    /// `stripOrderAndLimit` removes ORDER BY. Reject row-expanding functions in
    /// this query's own scope before it can remove an `ORDER BY arrayJoin(...)`
    /// expression and make the oracle validate a different query shape.
    if (hasArrayJoin(select) || hasPasteJoin(select) || expressionContainsArrayJoin(select))
        return false;

    auto ref_ast = select.clone();
    stripOrderAndLimit(ref_ast->as<ASTSelectQuery &>());
    String ref_sql = formatAST(ref_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    String wrapped_sql = fmt::format("SELECT * FROM ({})", ref_sql);
    if (wrapped_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    LOG_TRACE(logger, "Subquery wrap oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "Subquery wrap oracle: wrapped: {}", wrapped_sql);

    auto ref_rows_opt = executeAndCollectSortedRows(ref_sql, context);
    auto wrapped_rows_opt = executeAndCollectSortedRows(wrapped_sql, context);
    if (!ref_rows_opt || !wrapped_rows_opt)
        return false; /// Output exceeded MAX_ORACLE_OUTPUT_SIZE — skip.
    auto & ref_rows = *ref_rows_opt;
    auto & wrapped_rows = *wrapped_rows_opt;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(ref_rows, wrapped_rows, columnTypesOf(ref_sql, context)))
    {
        /// Both sides read the very same relation (`T` vs `SELECT * FROM (T)`) and
        /// the comparison is over sorted row-sets, so ordering is already
        /// normalized out. A difference can therefore only come from a
        /// non-deterministic read of the base query itself — e.g. a
        /// merge-collapsing engine read without `FINAL`
        /// (`SummingMergeTree`/`AggregatingMergeTree`/`ReplacingMergeTree`/
        /// `CollapsingMergeTree`), an `AggregateFunction` state column whose
        /// serialized bytes are not canonical, or a non-deterministic function.
        /// Re-execute the reference once more: if it is not stable across two
        /// consecutive runs the query is non-deterministic, so this is an oracle
        /// false positive rather than a subquery-wrapping bug — skip it.
        auto ref_rows_again_opt = executeAndCollectSortedRows(ref_sql, context);
        if (!ref_rows_again_opt || *ref_rows_again_opt != ref_rows)
            return false;

        raiseOracleMismatch(fmt::format(
            "Subquery wrap oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Wrapped query ({} rows): {}",
            ref_rows.size(), ref_sql,
            wrapped_rows.size(), wrapped_sql), context);
    }

    LOG_TRACE(logger, "Subquery wrap oracle passed ({} rows)", ref_rows.size());
    return true;
}


namespace
{
/// Format the context's non-default settings as `name=value, ...`. Attached
/// to every mismatch exception so a mismatch found mid-fuzz-sequence (where
/// earlier `SET`/`SETTINGS` mutations have drifted the session) is
/// reproducible standalone — without this, many real-looking mismatches
/// could not be reproduced because the active settings were unknown.
}

bool QueryOracleChecker::checkGroupByKeyPermutation(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// GROUP BY keys form a set, so permuting them cannot change the grouping and must yield the
    /// identical result multiset. A divergence is a real multi-key grouping / aggregation bug
    /// (e.g. two-level aggregation or aggregator key ordering that is sensitive to key order).
    if (!select.groupBy())
        return false;
    /// `GROUP BY ALL` has no explicit key list to permute; the totals/subtotal modifiers are
    /// order-sensitive (ROLLUP(a,b) != ROLLUP(b,a)). The global gate already rejects the
    /// modifiers, but guard here too.
    if (select.group_by_all || select.group_by_with_rollup || select.group_by_with_cube
        || select.group_by_with_grouping_sets || select.group_by_with_totals)
        return false;

    auto & keys = select.groupBy()->children;
    if (keys.size() < 2)
        return false; /// nothing to permute

    if (!isSafeForOracle(select))
        return false;
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    /// Reference: the query with ORDER BY / LIMIT / SETTINGS stripped (multiset comparison).
    auto ref_ast = select.clone();
    stripOrderAndLimit(ref_ast->as<ASTSelectQuery &>());

    /// Metamorphic: identical, but with the GROUP BY keys reversed.
    auto perm_ast = ref_ast->clone();
    {
        auto & sel = perm_ast->as<ASTSelectQuery &>();
        auto & perm_keys = sel.groupBy()->children;
        std::reverse(perm_keys.begin(), perm_keys.end());
    }

    const String ref_sql = formatAST(ref_ast);
    const String perm_sql = formatAST(perm_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH || perm_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "GROUP BY key permutation oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "GROUP BY key permutation oracle: permuted: {}", perm_sql);

    auto ref_rows_opt = OracleExec::executeRows(ref_sql, context, ResultShape::SortedBag);
    auto perm_rows_opt = OracleExec::executeRows(perm_sql, context, ResultShape::SortedBag);
    if (!ref_rows_opt || !perm_rows_opt)
        return false; /// output exceeded the result cap — skip rather than compare partial results

    /// Both sides read the corpus table in separate executions; require the reference to
    /// reproduce before trusting a mismatch (see the OracleExec::isStable stability rule).
    if (!OracleExec::isStable(ref_sql, *ref_rows_opt, context, ResultShape::SortedBag))
        return false;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(*ref_rows_opt, *perm_rows_opt, columnTypesOf(ref_sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "GROUP BY key permutation oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Permuted-keys query ({} rows): {}\n{}",
            ref_rows_opt->size(), ref_sql,
            perm_rows_opt->size(), perm_sql,
            OracleCompare::diffSummary(*ref_rows_opt, *perm_rows_opt)), context);
    }

    LOG_TRACE(logger, "GROUP BY key permutation oracle passed ({} rows)", ref_rows_opt->size());
    return true;
}

bool QueryOracleChecker::checkDistinctViaGroupBy(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// `SELECT DISTINCT <exprs> FROM ...` deduplicates the projected tuples; `SELECT <exprs>
    /// FROM ... GROUP BY <exprs>` produces one row per distinct projected tuple — the same set.
    /// The two run through different execution paths (DistinctStep vs the aggregator), so a
    /// divergence is a real bug. Bespoke gate (isSafeForOracle rejects DISTINCT by design).
    if (!select.distinct)
        return false;
    if (!select.select() || !select.tables())
        return false;
    /// DISTINCT combined with grouping/aggregation, or with row-limiting clauses that pick an
    /// arbitrary subset, is out of scope.
    if (select.groupBy() || select.having() || select.group_by_all || hasAggregates(select))
        return false;
    if (select.limitLength() || select.limitBy() || select.limitOffset()
        || select.limitAfter() || select.limitUntil())
        return false;
    if (select.prewhere() || select.qualify())
        return false;

    /// A bare/qualified `*` becomes a context-sensitive GROUP BY `*` after the rewrite (the
    /// global gate rejects asterisks in GROUP BY); keep them out. So are the `COLUMNS(...)`
    /// matchers, which derive directly from `IAST`: `setAlias` below throws `LOGICAL_ERROR` on them.
    /// `dynamic_cast`, not `as<...>`: `IAST::as` is an exact-typeid cast.
    for (const auto & expr : select.select()->children)
        if (!dynamic_cast<const ASTWithAlias *>(expr.get()))
            return false;

    if (hasArrayJoin(select) || hasPasteJoin(select) || expressionContainsArrayJoin(select))
        return false;
    if (referencesNonDeterministicDatabase(select))
        return false;
    if (!scanSelectListAndWith(select).window_functions.empty())
        return false;
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;

    /// Reference: the DISTINCT query with ORDER BY / LIMIT / SETTINGS stripped.
    auto ref_ast = select.clone();
    stripOrderAndLimit(ref_ast->as<ASTSelectQuery &>());

    /// Metamorphic: drop DISTINCT, GROUP BY the (alias-stripped) SELECT expressions.
    auto gb_ast = ref_ast->clone();
    {
        auto & sel = gb_ast->as<ASTSelectQuery &>();
        sel.distinct = false;
        auto group_by = make_intrusive<ASTExpressionList>();
        for (const auto & expr : sel.select()->children)
        {
            /// A constant does not split groups, and a bare integer literal as a GROUP BY key would
            /// be read as a projection position under `enable_positional_arguments`.
            if (expr->as<ASTLiteral>())
                continue;
            auto key = expr->clone();
            key->setAlias(""); /// GROUP BY keys are the raw expressions, not `expr AS x`
            group_by->children.push_back(std::move(key));
        }
        if (group_by->children.empty())
            return false;
        sel.setExpression(ASTSelectQuery::Expression::GROUP_BY, std::move(group_by));
    }

    const String ref_sql = formatAST(ref_ast);
    const String gb_sql = formatAST(gb_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH || gb_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "DISTINCT-via-GROUP-BY oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "DISTINCT-via-GROUP-BY oracle: grouped: {}", gb_sql);

    auto ref_rows_opt = OracleExec::executeRows(ref_sql, context, ResultShape::SortedBag);
    auto gb_rows_opt = OracleExec::executeRows(gb_sql, context, ResultShape::SortedBag);
    if (!ref_rows_opt || !gb_rows_opt)
        return false;

    if (!OracleExec::isStable(ref_sql, *ref_rows_opt, context, ResultShape::SortedBag))
        return false;

    /// DISTINCT keeps the first of `-0` and `0`, GROUP BY makes the key `0`: the same group.
    if (!OracleCompare::equalUpToZeroSign(*ref_rows_opt, *gb_rows_opt, columnTypesOf(ref_sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "DISTINCT-via-GROUP-BY oracle mismatch!\n"
            "Reference query ({} rows): {}\n"
            "Grouped query ({} rows): {}\n{}",
            ref_rows_opt->size(), ref_sql,
            gb_rows_opt->size(), gb_sql,
            OracleCompare::diffSummary(*ref_rows_opt, *gb_rows_opt)), context);
    }

    LOG_TRACE(logger, "DISTINCT-via-GROUP-BY oracle passed ({} rows)", ref_rows_opt->size());
    return true;
}

bool QueryOracleChecker::checkPrewhereEquivalence(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// On a single MergeTree-family table, PREWHERE is a transparent read-time optimization of
    /// WHERE: `SELECT ... WHERE p` and `SELECT ... PREWHERE p` must return the identical multiset.
    /// A divergence is a real PREWHERE bug. Bespoke gate (isSafeForOracle rejects PREWHERE and is
    /// too strict here — we need a single physical table, which resolveSingleTableStorage gives us).
    if (!select.where() || select.prewhere())
        return false;

    /// PREWHERE is only meaningful on a single MergeTree-family table (no JOIN / subquery / TF).
    auto storage = resolveSingleTableStorage(select, context);
    if (!storage || !storage->getName().ends_with("MergeTree"))
        return false;

    if (hasArrayJoin(select) || hasPasteJoin(select) || expressionContainsArrayJoin(select))
        return false;
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;
    /// A WHERE that defines an alias used elsewhere would move that alias definition into PREWHERE,
    /// changing scoping; skip such queries.
    if (clauseDefinesAliasUsedElsewhere(select, select.where(), context->getQueryParameters()))
        return false;
    /// `stripOrderAndLimit` below deletes the range-limit clauses from both sides, so a limited
    /// query would be validated as a different (unbounded) query than the one that ran; skip those.
    /// An unordered window function is also permitted to renumber rows across the two executions.
    if (select.limitLength() || select.limitBy() || select.limitOffset()
        || select.limitAfter() || select.limitUntil())
        return false;
    /// A window function anywhere, even with an ORDER BY: its ties are numbered in the order a plan emits them.
    if (hasWindowFunctionAnywhere(select.clone()))
        return false;

    /// Reference: the query as-is (WHERE p), ORDER BY / LIMIT / SETTINGS stripped.
    auto ref_ast = select.clone();
    stripOrderAndLimit(ref_ast->as<ASTSelectQuery &>());

    /// Variant: move WHERE into PREWHERE.
    auto pw_ast = ref_ast->clone();
    {
        auto & sel = pw_ast->as<ASTSelectQuery &>();
        auto predicate = sel.where()->clone();
        sel.setExpression(ASTSelectQuery::Expression::WHERE, {});
        sel.setExpression(ASTSelectQuery::Expression::PREWHERE, std::move(predicate));
    }

    const String ref_sql = formatAST(ref_ast);
    const String pw_sql = formatAST(pw_ast);
    if (ref_sql.size() > MAX_ORACLE_QUERY_LENGTH || pw_sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "PREWHERE-equivalence oracle: reference: {}", ref_sql);
    LOG_TRACE(logger, "PREWHERE-equivalence oracle: prewhere: {}", pw_sql);

    /// Keep the optimizer from moving the reference WHERE into PREWHERE itself: then both sides
    /// would filter through PREWHERE and a PREWHERE bug would show on both.
    const SettingsOverlay ref_overlay = {{"optimize_move_to_prewhere", Field(false)}};
    auto ref_rows_opt = OracleExec::executeRows(ref_sql, context, ResultShape::SortedBag, ref_overlay);
    auto pw_rows_opt = OracleExec::executeRows(pw_sql, context, ResultShape::SortedBag);
    if (!ref_rows_opt || !pw_rows_opt)
        return false;

    if (!OracleExec::isStable(ref_sql, *ref_rows_opt, context, ResultShape::SortedBag, ref_overlay))
        return false;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(*ref_rows_opt, *pw_rows_opt, columnTypesOf(ref_sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "PREWHERE-equivalence oracle mismatch!\n"
            "Reference (WHERE) query ({} rows): {}\n"
            "PREWHERE query ({} rows): {}\n{}",
            ref_rows_opt->size(), ref_sql,
            pw_rows_opt->size(), pw_sql,
            OracleCompare::diffSummary(*ref_rows_opt, *pw_rows_opt)), context);
    }

    LOG_TRACE(logger, "PREWHERE-equivalence oracle passed ({} rows)", ref_rows_opt->size());
    return true;
}

namespace
{

/// True if `where` references a column that some secondary (skip) index of the table is built on;
/// only then can `use_skip_indexes` change the read path.
bool whereTouchesSkipIndexColumn(const ASTPtr & where, const IndicesDescription & indices)
{
    if (!where || indices.empty())
        return false;
    std::unordered_set<String> indexed;
    for (const auto & index : indices)
    {
        for (const auto & column : index.column_names)
            indexed.insert(column);
        /// For an index on an expression, e.g. `INDEX i lower(s)`, `column_names` names the result
        /// (`lower(s)`); the predicate names the source column `s`.
        if (index.expression)
            for (const auto & column : index.expression->getRequiredColumns())
                indexed.insert(column);
    }
    std::function<bool(const ASTPtr &)> walk = [&](const ASTPtr & node) -> bool
    {
        if (!node)
            return false;
        if (const auto * ident = node->as<ASTIdentifier>())
            if (indexed.contains(ident->shortName()))
                return true;
        for (const auto & child : node->children)
            if (walk(child))
                return true;
        return false;
    };
    return walk(where);
}

/// True if the subtree contains at least one function call (anything the expression JIT could compile).
bool containsFunctionCall(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (ast->as<ASTFunction>())
        return true;
    for (const auto & child : ast->children)
        if (containsFunctionCall(child))
            return true;
    return false;
}

/// True if the FROM clause has a JOIN or a subquery — the shapes where unused columns can arise.
bool hasJoinOrSubquerySource(const ASTSelectQuery & select)
{
    if (!select.tables())
        return false;
    for (const auto & child : select.tables()->children)
    {
        const auto * elem = child->as<ASTTablesInSelectQueryElement>();
        if (!elem)
            continue;
        if (elem->table_join)
            return true;
        if (const auto * te = elem->table_expression ? elem->table_expression->as<ASTTableExpression>() : nullptr)
            if (te->subquery)
                return true;
    }
    return false;
}

}

bool QueryOracleChecker::checkSkipIndexEquivalence(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// Skip (data-skipping) indexes only prune granules that cannot match; they must never change
    /// the result. Running byte-identical SQL with `use_skip_indexes=0` vs `=1` must return the
    /// identical multiset — a difference is a real granule-pruning bug. Both sides run the SAME
    /// text (only the setting differs), so the usual structural gates that protect AST rewrites do
    /// not apply; require a single MergeTree-family table and a WHERE (nothing to prune otherwise).
    if (!select.where())
        return false;

    auto storage = resolveSingleTableStorage(select, context);
    if (!storage || !storage->getName().ends_with("MergeTree"))
        return false;

    /// `use_skip_indexes` is only consulted when the table has a secondary index AND the predicate
    /// touches an indexed column; otherwise both runs take the identical read path and the
    /// comparison would be a no-op counted as a check.
    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
    if (!whereTouchesSkipIndexColumn(select.where(), metadata_snapshot->getSecondaryIndices()))
        return false;

    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;
    /// `stripOrderAndLimit` below deletes the range-limit clauses, so a limited query would be
    /// validated as a different (unbounded) query than the one that ran; skip those. An unordered
    /// window function is also permitted to renumber rows across the two executions.
    if (select.limitLength() || select.limitBy() || select.limitOffset()
        || select.limitAfter() || select.limitUntil())
        return false;
    /// A window function anywhere, even with an ORDER BY: its ties are numbered in the order a plan emits them.
    if (hasWindowFunctionAnywhere(select.clone()))
        return false;
    /// `stripOrderAndLimit` also removes ORDER BY, and an `arrayJoin` there multiplies the rows.
    if (expressionContainsArrayJoin(select.orderBy()))
        return false;

    /// Strip ORDER BY / LIMIT / SETTINGS (the last so the query cannot override our overlay) and
    /// compare the row multiset.
    auto q_ast = select.clone();
    stripOrderAndLimit(q_ast->as<ASTSelectQuery &>());
    const String sql = formatAST(q_ast);
    if (sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "skip-index-equivalence oracle: {}", sql);

    const std::vector<std::pair<String, Field>> off{{"use_skip_indexes", Field(UInt64(0))}};
    const std::vector<std::pair<String, Field>> on{{"use_skip_indexes", Field(UInt64(1))}};

    auto off_rows_opt = OracleExec::executeRows(sql, context, ResultShape::SortedBag, off);
    auto on_rows_opt = OracleExec::executeRows(sql, context, ResultShape::SortedBag, on);
    if (!off_rows_opt || !on_rows_opt)
        return false;

    if (!OracleExec::isStable(sql, *off_rows_opt, context, ResultShape::SortedBag, off))
        return false;

    /// A join or a correlated subquery over a float key may keep another of `-0` and `0` in each form.
    if (!OracleCompare::equalUpToZeroSign(*off_rows_opt, *on_rows_opt, columnTypesOf(sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "skip-index-equivalence oracle mismatch!\n"
            "use_skip_indexes=0 ({} rows) vs use_skip_indexes=1 ({} rows): {}\n{}",
            off_rows_opt->size(), on_rows_opt->size(), sql,
            OracleCompare::diffSummary(*off_rows_opt, *on_rows_opt)), context);
    }

    LOG_TRACE(logger, "skip-index-equivalence oracle passed ({} rows)", off_rows_opt->size());
    return true;
}

bool QueryOracleChecker::checkSettingFlipSweep(const ASTSelectQuery & select, const ContextMutablePtr & context)
{
    /// Toggle one result-invariant optimizer/cache setting off vs on and require byte-identical SQL
    /// to return the identical multiset. These settings are pure optimizations/caches that must
    /// never change the result, so a divergence is a real bug. Both sides run the same text, so the
    /// structural gates that protect AST rewrites do not apply — only determinism + read stability.
    /// Settings already covered by checkDQP are intentionally NOT repeated here.
    /// Each flip is only consulted on a specific query shape; comparing 0 vs 1 on a query that never
    /// reaches the toggled code path is a no-op that must not be counted as a check. Settings whose
    /// code path needs an ORDER BY or LIMIT (`read_in_order_use_virtual_row`,
    /// `query_plan_optimize_lazy_materialization`, `compile_sort_description`,
    /// `optimize_sorting_by_input_stream_properties`) are excluded outright: `stripOrderAndLimit`
    /// removes exactly the clauses they act on, so they could never be exercised here.
    /// `enable_memory_bound_merging_of_aggregation_results` is consulted only when merging the
    /// aggregation states of remote or parallel replicas, which an oracle sub-query never does here,
    /// so it is not swept either.
    if (!select.tables())
        return false;
    if (hasNonDeterministicFunctions(select.clone(), context))
        return false;
    /// `stripOrderAndLimit` below deletes the range-limit clauses, so a limited query would be
    /// validated as a different (unbounded) query than the one that ran; skip those. An unordered
    /// window function is also permitted to renumber rows across the two executions.
    if (select.limitLength() || select.limitBy() || select.limitOffset()
        || select.limitAfter() || select.limitUntil())
        return false;
    /// A window function anywhere, even with an ORDER BY: its ties are numbered in the order a plan emits them.
    if (hasWindowFunctionAnywhere(select.clone()))
        return false;
    /// `stripOrderAndLimit` also removes ORDER BY, and an `arrayJoin` there multiplies the rows.
    if (expressionContainsArrayJoin(select.orderBy()))
        return false;

    const auto storage = resolveSingleTableStorage(select, context);
    const bool merge_tree_scan = storage && storage->getName().ends_with("MergeTree");
    const bool has_filter = select.where() || select.prewhere();
    const bool has_functions = containsFunctionCall(select.select()) || containsFunctionCall(select.where())
        || containsFunctionCall(select.prewhere()) || containsFunctionCall(select.having());

    /// The plan optimizations below are applied only under `query_plan_enable_optimizations`; with it
    /// off, flipping one compares the same plan twice.
    const bool plan_optimizations = context->getSettingsRef()[Setting::query_plan_enable_optimizations];

    std::vector<std::string_view> flips;
    /// Caches / read-time optimizations: need a condition over a MergeTree read.
    if (has_filter && merge_tree_scan)
        flips.push_back("use_query_condition_cache");
    /// PREWHERE optimization: needs a WHERE that could be moved, over a MergeTree read.
    if (plan_optimizations && select.where() && merge_tree_scan)
        flips.push_back("optimize_move_to_prewhere");
    /// DISTINCT-in-order: needs a DistinctStep over an ordered MergeTree read.
    if (plan_optimizations && select.distinct && merge_tree_scan)
        flips.push_back("optimize_distinct_in_order");
    /// Expression / aggregate JIT: need something to compile. `compile_aggregate_expressions`
    /// only affects the compilation of aggregate *functions*, so a bare `GROUP BY` without an
    /// aggregate (e.g. `SELECT a FROM t GROUP BY a`) must not arm it.
    if (has_functions)
        flips.push_back("compile_expressions");
    if (hasAggregates(select))
        flips.push_back("compile_aggregate_expressions");
    /// Aggregation in order: reads in order only when the GROUP BY keys start with the sorting key
    /// of the MergeTree table, so require the first key to be its first sorting-key column.
    if (plan_optimizations && select.groupBy() && !select.groupBy()->children.empty() && merge_tree_scan)
    {
        const auto * first_key = select.groupBy()->children.front()->as<ASTIdentifier>();
        const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        const Names sorting_key = metadata_snapshot->getSortingKeyColumns();
        if (first_key && !sorting_key.empty() && first_key->shortName() == sorting_key.front())
            flips.push_back("optimize_aggregation_in_order");
    }
    /// Plan-shape optimizations: need filters / unused-column producers respectively.
    if (plan_optimizations && has_filter)
        flips.push_back("query_plan_merge_filters");
    if (plan_optimizations && hasJoinOrSubquerySource(select))
        flips.push_back("query_plan_remove_unused_columns");
    /// The flip is applied as an overlay on top of the oracle context's pins, so flipping a pinned
    /// setting would silently undo a neutralization on both sides; never sweep one.
    std::erase_if(flips, [](std::string_view name) { return isPinnedByOracleContext(name); });
    if (flips.empty())
        return false;

    const std::string_view flip = flips[thread_local_rng() % flips.size()];

    /// Strip ORDER BY / LIMIT / SETTINGS (so the query cannot override our overlay) and compare
    /// the row multiset.
    auto q_ast = select.clone();
    stripOrderAndLimit(q_ast->as<ASTSelectQuery &>());
    const String sql = formatAST(q_ast);
    if (sql.size() > MAX_ORACLE_QUERY_LENGTH)
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "setting-flip-sweep oracle ({}): {}", flip, sql);

    std::vector<std::pair<String, Field>> off{{String(flip), Field(UInt64(0))}};
    std::vector<std::pair<String, Field>> on{{String(flip), Field(UInt64(1))}};
    /// The JIT compile thresholds default to 3, so the first execution of a unique fuzzed query
    /// never reaches compiled code and the on-side flip would be a no-op. Lower the matching
    /// threshold on both sides (it is inert when the compile flag is off) so flipping the flag
    /// actually exercises the compiled path it is meant to validate.
    if (flip == "compile_expressions")
    {
        off.emplace_back("min_count_to_compile_expression", Field(UInt64(0)));
        on.emplace_back("min_count_to_compile_expression", Field(UInt64(0)));
    }
    else if (flip == "compile_aggregate_expressions")
    {
        off.emplace_back("min_count_to_compile_aggregate_expression", Field(UInt64(0)));
        on.emplace_back("min_count_to_compile_aggregate_expression", Field(UInt64(0)));
    }

    auto off_rows_opt = OracleExec::executeRows(sql, context, ResultShape::SortedBag, off);
    auto on_rows_opt = OracleExec::executeRows(sql, context, ResultShape::SortedBag, on);
    if (!off_rows_opt || !on_rows_opt)
        return false;

    if (!OracleExec::isStable(sql, *off_rows_opt, context, ResultShape::SortedBag, off))
        return false;

    /// A flipped setting can change the order of the rows, so `min`, `max` or DISTINCT keep another of `-0` and `0`.
    if (!OracleCompare::equalUpToZeroSign(*off_rows_opt, *on_rows_opt, columnTypesOf(sql, context)))
    {
        raiseOracleMismatch(fmt::format(
            "setting-flip-sweep oracle mismatch!\n"
            "{}=0 ({} rows) vs {}=1 ({} rows): {}\n{}",
            flip, off_rows_opt->size(), flip, on_rows_opt->size(), sql,
            OracleCompare::diffSummary(*off_rows_opt, *on_rows_opt)), context);
    }

    LOG_TRACE(logger, "setting-flip-sweep oracle passed ({}, {} rows)", flip, off_rows_opt->size());
    return true;
}

bool QueryOracleChecker::checkCodecRoundtrip(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: ignores the fuzzed query and instead checks that codecs are lossless.
    /// Identical data stored under CODEC(NONE) vs compression codecs must read back identical; a
    /// difference is a real codec (de)compression bug. Rate-limited to keep fixture churn low.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("codec", context);
    if (!fixture.valid())
        return false;

    const String plain = fixture.allocName("plain");
    const String coded = fixture.allocName("coded");

    if (!fixture.execute(
            "CREATE TABLE " + plain + " (k UInt64 CODEC(NONE), i Int64 CODEC(NONE), f Float64 CODEC(NONE),"
            " s String CODEC(NONE)) ENGINE = MergeTree ORDER BY k"))
        return false;
    const String coded_create_prefix = "CREATE TABLE ";
    const String coded_create_suffix = " (k UInt64, i Int64 CODEC(Delta, LZ4), f Float64 CODEC(Gorilla, ZSTD),"
        " s String CODEC(ZSTD)) ENGINE = MergeTree ORDER BY k";
    if (!fixture.execute(coded_create_prefix + coded + coded_create_suffix))
        return false;

    /// Deterministic identical seed for both (INSERT ... SELECT FROM numbers; never rand/now).
    const String seed = " SELECT number, toInt64(number) * 7 - 100, number * 0.5, toString(number % 97) FROM numbers(500)";
    if (!fixture.execute("INSERT INTO " + plain + seed))
        return false;
    /// The write of the coded table compresses the data, so its failure can itself be the codec bug.
    /// Both INSERTs run in the same fixture context with the same data, so only an error a broken
    /// codec can raise counts (see `isPossibleCodecFailure`); one that reproduces on a fresh table with
    /// the same codecs (so a partly written first attempt cannot affect it) is reported.
    if (const auto coded_insert = fixture.tryExecute("INSERT INTO " + coded + seed); coded_insert.error_code)
    {
        if (coded_insert.error_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "{}", coded_insert.error_message);
        if (!isPossibleCodecFailure(*coded_insert.error_code))
            return false;
        const String coded_again = fixture.allocName("coded");
        if (!fixture.execute(coded_create_prefix + coded_again + coded_create_suffix))
            return false;
        const auto again = fixture.tryExecute("INSERT INTO " + coded_again + seed);
        if (again.error_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "{}", again.error_message);
        if (again.error_code != coded_insert.error_code)
            return false;

        ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
        raiseOracleMismatch(fmt::format(
            "codec round-trip oracle mismatch!\n"
            "INSERT into CODEC(NONE) table {} succeeded, but INSERT into codec tables {} and {} failed: {}",
            plain, coded, coded_again, coded_insert.error_message), context, &fixture);
    }

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "codec round-trip oracle: {} (CODEC(NONE)) vs {} (codecs)", plain, coded);

    /// Error-observing execution: a one-sided failure (the reference reads fine but the codec
    /// table throws while compressing/decompressing) is itself the codec bug this oracle exists
    /// to catch, so it must not be downgraded to a skip by the dispatch's catch-all.
    const String coded_sql = "SELECT * FROM " + coded;
    auto plain_out = OracleExec::tryExecuteRows("SELECT * FROM " + plain, fixture.context(), ResultShape::SortedBag);
    auto coded_out = OracleExec::tryExecuteRows(coded_sql, fixture.context(), ResultShape::SortedBag);

    /// A disconnected client ends the sweep; the fixture drops its tables while this unwinds.
    for (const auto * out : {&plain_out, &coded_out})
        if (out->error_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "{}", out->error_message);

    /// The CODEC(NONE) reference read must itself succeed for any comparison to be meaningful; if
    /// even the control overflows or fails there is nothing trustworthy to compare against — skip.
    if (plain_out.overflow || plain_out.error_code || !plain_out.rows)
        return false;
    /// A coded-side overflow is not a bug (the data merely formatted larger) — skip.
    if (coded_out.overflow)
        return false;

    if (coded_out.error_code || !coded_out.rows)
    {
        /// Only an error a broken codec can raise counts (see `isPossibleCodecFailure`), and a codec
        /// failure reproduces on the same parts.
        if (!coded_out.error_code || !isPossibleCodecFailure(*coded_out.error_code))
            return false;
        auto coded_again = OracleExec::tryExecuteRows(coded_sql, fixture.context(), ResultShape::SortedBag);
        if (coded_again.error_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "{}", coded_again.error_message);
        if (coded_again.error_code != coded_out.error_code)
            return false;

        raiseOracleMismatch(fmt::format(
            "codec round-trip oracle mismatch!\n"
            "CODEC(NONE) table {} read {} rows, but codec table {} failed to read: {}",
            plain, plain_out.rows->size(), coded, coded_out.error_message), context, &fixture);
    }

    if (!OracleCompare::equal(*plain_out.rows, *coded_out.rows))
    {
        raiseOracleMismatch(fmt::format(
            "codec round-trip oracle mismatch!\n"
            "CODEC(NONE) table {} ({} rows) vs codec table {} ({} rows)\n{}",
            plain, plain_out.rows->size(), coded, coded_out.rows->size(),
            OracleCompare::diffSummary(*plain_out.rows, *coded_out.rows)), context, &fixture);
    }

    LOG_TRACE(logger, "codec round-trip oracle passed ({} rows)", plain_out.rows->size());
    return true;
}

bool QueryOracleChecker::checkEngineEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: the storage engine must not change the logical data. Identical schema and
    /// deterministic seed in a MergeTree vs a row-based engine must read back the identical multiset;
    /// a difference is a real engine read/serialization bug. Rate-limited to keep fixture churn low.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("engine", context);
    if (!fixture.valid())
        return false;

    static constexpr std::array<std::string_view, 4> row_engines = {"Memory", "TinyLog", "StripeLog", "Log"};
    const std::string_view other_engine = row_engines[thread_local_rng() % row_engines.size()];

    const String mt = fixture.allocName("mt");
    const String other = fixture.allocName("row");

    /// A schema with varied types to stress each engine's serialization.
    const String columns = " (k UInt64, i Int64, f Float64, s String, n Nullable(Int64),"
                           " a Array(Int32), fs FixedString(4), dt DateTime)";
    if (!fixture.execute("CREATE TABLE " + mt + columns + " ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute("CREATE TABLE " + other + columns + " ENGINE = " + String(other_engine)))
        return false;

    const String seed = " SELECT number, toInt64(number) * 3 - 200, number * 0.25,"
                        " toString(number % 91), if(number % 6 = 0, NULL, toInt64(number)),"
                        " range(number % 5), toFixedString(toString(number % 900), 4),"
                        " toDateTime('2021-01-01 00:00:00') + number FROM numbers(400)";
    if (!fixture.execute("INSERT INTO " + mt + seed) || !fixture.execute("INSERT INTO " + other + seed))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "engine-equivalence oracle: {} (MergeTree) vs {} ({})", mt, other, other_engine);

    auto mt_rows_opt = OracleExec::executeRows("SELECT * FROM " + mt, fixture.context(), ResultShape::SortedBag);
    auto other_rows_opt = OracleExec::executeRows("SELECT * FROM " + other, fixture.context(), ResultShape::SortedBag);
    if (!mt_rows_opt || !other_rows_opt)
        return false;

    if (!OracleCompare::equal(*mt_rows_opt, *other_rows_opt))
    {
        raiseOracleMismatch(fmt::format(
            "engine-equivalence oracle mismatch!\n"
            "MergeTree table {} ({} rows) vs {} table {} ({} rows)\n{}",
            mt, mt_rows_opt->size(), other_engine, other, other_rows_opt->size(),
            OracleCompare::diffSummary(*mt_rows_opt, *other_rows_opt)), context, &fixture);
    }

    LOG_TRACE(logger, "engine-equivalence oracle passed ({} rows)", mt_rows_opt->size());
    return true;
}

bool QueryOracleChecker::checkPartitionEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: PARTITION BY is transparent to query results. The same query over
    /// identical data in a partitioned vs a non-partitioned MergeTree must return the identical
    /// multiset; a difference is a real partition-pruning or cross-partition-merge bug. Only exact
    /// (integer) aggregates are used, so cross-partition merging cannot differ by float rounding.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("partition", context);
    if (!fixture.valid())
        return false;

    const String part = fixture.allocName("part");
    const String nopart = fixture.allocName("nopart");
    const String cols = " (k UInt64, g UInt8, v Int64, s String)";
    if (!fixture.execute("CREATE TABLE " + part + cols + " ENGINE = MergeTree PARTITION BY g ORDER BY k"))
        return false;
    if (!fixture.execute("CREATE TABLE " + nopart + cols + " ENGINE = MergeTree ORDER BY k"))
        return false;

    const String seed = " SELECT number, number % 8, toInt64(number) * 3 - 500, toString(number % 53) FROM numbers(600)";
    if (!fixture.execute("INSERT INTO " + part + seed) || !fixture.execute("INSERT INTO " + nopart + seed))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "partition-equivalence oracle: {} (partitioned) vs {}", part, nopart);

    /// Representative queries; each must return the same multiset from both tables. {prefix, suffix}
    /// with the table name spliced in between.
    static const std::array<std::pair<std::string_view, std::string_view>, 3> query_shapes = {{
        {"SELECT k, g, v, s FROM ", ""},
        {"SELECT g, count(), sum(v), min(v), max(v) FROM ", " GROUP BY g"},
        {"SELECT k, v FROM ", " WHERE v > 0 AND g < 4"},
    }};

    for (const auto & [prefix, suffix] : query_shapes)
    {
        const String qp = String(prefix) + part + String(suffix);
        const String qn = String(prefix) + nopart + String(suffix);
        auto part_rows_opt = OracleExec::executeRows(qp, fixture.context(), ResultShape::SortedBag);
        auto nopart_rows_opt = OracleExec::executeRows(qn, fixture.context(), ResultShape::SortedBag);
        if (!part_rows_opt || !nopart_rows_opt)
            return false;

        if (!OracleCompare::equal(*part_rows_opt, *nopart_rows_opt))
        {
            raiseOracleMismatch(fmt::format(
                "partition-equivalence oracle mismatch!\n"
                "partitioned ({} rows): {}\n"
                "non-partitioned ({} rows): {}\n{}",
                part_rows_opt->size(), qp,
                nopart_rows_opt->size(), qn,
                OracleCompare::diffSummary(*part_rows_opt, *nopart_rows_opt)), context, &fixture);
        }
    }

    LOG_TRACE(logger, "partition-equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkLowCardinalityEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: LowCardinality(T) is a storage encoding of T with identical logical
    /// values. The same query over identical data stored as LowCardinality(String) vs plain String
    /// must read back and group identically; a difference is a real LowCardinality bug.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("lowcard", context);
    if (!fixture.valid())
        return false;

    const String lc = fixture.allocName("lc");
    const String plain = fixture.allocName("plain");
    if (!fixture.execute("CREATE TABLE " + lc + " (k UInt64, s LowCardinality(String), n Int64) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute("CREATE TABLE " + plain + " (k UInt64, s String, n Int64) ENGINE = MergeTree ORDER BY k"))
        return false;

    const String seed = " SELECT number, toString(number % 37), toInt64(number) * 5 - 300 FROM numbers(500)";
    if (!fixture.execute("INSERT INTO " + lc + seed) || !fixture.execute("INSERT INTO " + plain + seed))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "LowCardinality-equivalence oracle: {} (LC) vs {}", lc, plain);

    static const std::array<std::pair<std::string_view, std::string_view>, 3> query_shapes = {{
        {"SELECT k, s, n FROM ", ""},
        {"SELECT s, count(), sum(n) FROM ", " GROUP BY s"},
        {"SELECT k, s FROM ", " WHERE s > '2'"},
    }};

    for (const auto & [prefix, suffix] : query_shapes)
    {
        const String qlc = String(prefix) + lc + String(suffix);
        const String qpl = String(prefix) + plain + String(suffix);
        auto lc_rows_opt = OracleExec::executeRows(qlc, fixture.context(), ResultShape::SortedBag);
        auto plain_rows_opt = OracleExec::executeRows(qpl, fixture.context(), ResultShape::SortedBag);
        if (!lc_rows_opt || !plain_rows_opt)
            return false;

        if (!OracleCompare::equal(*lc_rows_opt, *plain_rows_opt))
        {
            raiseOracleMismatch(fmt::format(
                "LowCardinality-equivalence oracle mismatch!\n"
                "LowCardinality ({} rows): {}\n"
                "plain ({} rows): {}\n{}",
                lc_rows_opt->size(), qlc,
                plain_rows_opt->size(), qpl,
                OracleCompare::diffSummary(*lc_rows_opt, *plain_rows_opt)), context, &fixture);
        }
    }

    LOG_TRACE(logger, "LowCardinality-equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkSampleEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: SAMPLE 1.0 reads the entire table (sample coefficient 1 = 100%), so on a
    /// table with a SAMPLE BY key the same query with SAMPLE 1.0 must return the identical multiset
    /// as without it; a difference is a real sampling bug. Rate-limited.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("sample", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    /// SAMPLE BY must be part of the primary key.
    if (!fixture.execute(
            "CREATE TABLE " + tbl + " (k UInt64, v Int64, s String) ENGINE = MergeTree"
            " ORDER BY (intHash32(k)) SAMPLE BY intHash32(k)"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number, toInt64(number) * 2 - 100, toString(number % 61) FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "SAMPLE-equivalence oracle: {}", tbl);

    static const std::array<std::pair<std::string_view, std::string_view>, 2> query_shapes = {{
        {"SELECT k, v, s FROM ", ""},
        {"SELECT count(), sum(v) FROM ", ""},
    }};

    for (const auto & [prefix, suffix] : query_shapes)
    {
        const String q_full = String(prefix) + tbl + String(suffix);
        const String q_sample = String(prefix) + tbl + " SAMPLE 1.0" + String(suffix);
        auto full_rows_opt = OracleExec::executeRows(q_full, fixture.context(), ResultShape::SortedBag);
        auto sample_rows_opt = OracleExec::executeRows(q_sample, fixture.context(), ResultShape::SortedBag);
        if (!full_rows_opt || !sample_rows_opt)
            return false;

        if (!OracleCompare::equal(*full_rows_opt, *sample_rows_opt))
        {
            raiseOracleMismatch(fmt::format(
                "SAMPLE-equivalence oracle mismatch!\n"
                "no SAMPLE ({} rows): {}\n"
                "SAMPLE 1.0 ({} rows): {}\n{}",
                full_rows_opt->size(), q_full,
                sample_rows_opt->size(), q_sample,
                OracleCompare::diffSummary(*full_rows_opt, *sample_rows_opt)), context, &fixture);
        }
    }

    LOG_TRACE(logger, "SAMPLE-equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkProjectionEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: a projection is a redundant re-sorted/aggregated copy that must never
    /// change results. The same query with optimize_use_projections=0 vs =1 must be identical; a
    /// difference is a real projection bug. Only INTEGER aggregates are used: float sums are
    /// non-associative, so the projection (pre-aggregated) vs base-table (aggregated at read) paths
    /// could differ by rounding and produce a false positive.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("projection", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute(
            "CREATE TABLE " + tbl + " (k UInt64, g UInt8, v Int64,"
            " PROJECTION agg (SELECT g, sum(v), count() GROUP BY g)) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number, number % 10, toInt64(number) * 3 - 500 FROM numbers(2000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "projection-equivalence oracle: {}", tbl);

    const std::vector<std::pair<String, Field>> proj_off{{"optimize_use_projections", Field(UInt64(0))}};
    const std::vector<std::pair<String, Field>> proj_on{
        {"optimize_use_projections", Field(UInt64(1))}, {"optimize_use_implicit_projections", Field(UInt64(1))}};

    static const std::array<std::string_view, 2> queries = {
        "SELECT g, sum(v), count() FROM ",
        "SELECT g, count() FROM ",
    };
    for (const std::string_view q_prefix : queries)
    {
        const String sql = String(q_prefix) + tbl + " GROUP BY g";
        auto off_rows_opt = OracleExec::executeRows(sql, fixture.context(), ResultShape::SortedBag, proj_off);
        auto on_rows_opt = OracleExec::executeRows(sql, fixture.context(), ResultShape::SortedBag, proj_on);
        if (!off_rows_opt || !on_rows_opt)
            return false;

        if (!OracleCompare::equal(*off_rows_opt, *on_rows_opt))
        {
            raiseOracleMismatch(fmt::format(
                "projection-equivalence oracle mismatch!\n"
                "optimize_use_projections=0 ({} rows) vs =1 ({} rows): {}\n{}",
                off_rows_opt->size(), on_rows_opt->size(), sql,
                OracleCompare::diffSummary(*off_rows_opt, *on_rows_opt)), context, &fixture);
        }
    }

    LOG_TRACE(logger, "projection-equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkAggregateIfIdentity(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: the -If aggregate combinator must equal the same aggregate computed by a
    /// DIFFERENT path (arithmetic/if masking), not via FILTER (which may just be rewritten to -If,
    /// making the check vacuous). All identities below are provably exact for integer inputs:
    ///   countIf(c)      == sum(toUInt64(c))
    ///   sumIf(v, c)     == sum(v * toInt64(c))            (v*0=0, v*1=v; both sum the same values)
    ///   maxIf(v, c)     == max(if(c, v, NULL))            (max ignores the NULL else)
    ///   minIf(v, c)     == min(if(c, v, NULL))
    ///   uniqExactIf(v,c)== uniqExact(if(c, v, NULL))      (uniqExact ignores NULL)
    /// A divergence is a real -If / aggregation bug. Comparison is a single server-side boolean
    /// (typed computation policy), read via executeScalar.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("aggif", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt64, v Int64, c UInt8) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number, toInt64(number) * 7 - 300, toUInt8(number % 3) FROM numbers(800)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "aggregate-If identity oracle: {}", tbl);

    const String probe =
        "SELECT (countIf(c = 1) IS NOT DISTINCT FROM sum(toUInt64(c = 1)))"
        " AND (sumIf(v, c = 1) IS NOT DISTINCT FROM sum(v * toInt64(c = 1)))"
        " AND (maxIf(v, c = 1) IS NOT DISTINCT FROM max(if(c = 1, v, NULL)))"
        " AND (minIf(v, c = 1) IS NOT DISTINCT FROM min(if(c = 1, v, NULL)))"
        " AND (uniqExactIf(v, c = 1) IS NOT DISTINCT FROM uniqExact(if(c = 1, v, NULL)))"
        " FROM " + tbl;

    auto value = OracleExec::executeScalar(probe, fixture.context());
    if (!value || value->isNull())
        return false; /// could not evaluate the identity — skip rather than risk a false positive

    UInt64 all_hold = 0;
    try
    {
        all_hold = value->safeGet<UInt64>();
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return false;
    }

    if (all_hold != 1)
    {
        raiseOracleMismatch(fmt::format(
            "aggregate-If identity oracle mismatch!\n"
            "One of countIf/sumIf/maxIf/minIf/uniqExactIf disagrees with its masking equivalent on table {}.\n"
            "Probe: {}",
            tbl, probe), context, &fixture);
    }

    LOG_TRACE(logger, "aggregate-If identity oracle passed");
    return true;
}

bool QueryOracleChecker::checkNullIdentity(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: sound NULL-handling equivalences that must hold for every row over
    /// Nullable data (each verified with IS NOT DISTINCT FROM so NULL==NULL counts as equal):
    ///   ifNull(a, b)   == if(isNull(a), b, a)
    ///   coalesce(a, b) == ifNull(a, b)
    ///   nullIf(a, b)   == if(a = b, NULL, a)
    ///   isNull(a)      == (a IS NULL)
    ///   isNotNull(a)   == (a IS NOT NULL)
    /// The probe counts violating rows across all identities; a non-zero count is a real bug.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("nullid", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt64, a Nullable(Int64), b Nullable(Int64)) ENGINE = MergeTree ORDER BY k"))
        return false;
    /// Mix of NULL/non-NULL, and rows where a=b, a!=b, either NULL.
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number,"
            " if(number % 4 = 0, NULL, toInt64(number % 20)),"
            " if(number % 5 = 0, NULL, toInt64(number % 20)) FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "NULL-identity oracle: {}", tbl);

    const String probe =
        "SELECT countIf(NOT (ifNull(a, b) IS NOT DISTINCT FROM if(isNull(a), b, a)))"
        " + countIf(NOT (coalesce(a, b) IS NOT DISTINCT FROM ifNull(a, b)))"
        " + countIf(NOT (nullIf(a, b) IS NOT DISTINCT FROM if(a = b, NULL, a)))"
        " + countIf(isNull(a) != (a IS NULL))"
        " + countIf(isNotNull(a) != (a IS NOT NULL))"
        " FROM " + tbl;

    auto value = OracleExec::executeScalar(probe, fixture.context());
    if (!value || value->isNull())
        return false;

    UInt64 violations = 0;
    try
    {
        violations = value->safeGet<UInt64>();
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return false;
    }

    if (violations != 0)
    {
        raiseOracleMismatch(fmt::format(
            "NULL-identity oracle mismatch!\n"
            "{} rows violate a NULL-handling identity (ifNull/coalesce/nullIf/isNull) on table {}.\n"
            "Probe: {}",
            violations, tbl, probe), context, &fixture);
    }

    LOG_TRACE(logger, "NULL-identity oracle passed");
    return true;
}

bool QueryOracleChecker::checkCastRoundtrip(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: integers and Dates have an exact textual representation, so a round-trip
    /// through String must return the original value: CAST(CAST(x AS String) AS T) == x. A violation
    /// is a real CAST / number-or-date parsing bug. (Floats are deliberately excluded — text
    /// round-trips are not guaranteed bit-exact.) The probe counts violating rows (expected 0).
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("cast", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt64, i Int64, u UInt64, d Date) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number, toInt64(number) * 7 - 500, toUInt64(number) * 3,"
            " toDate('2000-01-01') + (number % 9000) FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "CAST round-trip oracle: {}", tbl);

    const String probe =
        "SELECT countIf(CAST(CAST(i AS String) AS Int64) != i)"
        " + countIf(CAST(CAST(u AS String) AS UInt64) != u)"
        " + countIf(CAST(CAST(d AS String) AS Date) != d)"
        " + countIf(CAST(i AS Int64) != i)"
        " FROM " + tbl;

    auto value = OracleExec::executeScalar(probe, fixture.context());
    if (!value || value->isNull())
        return false;

    UInt64 violations = 0;
    try
    {
        violations = value->safeGet<UInt64>();
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return false;
    }

    if (violations != 0)
    {
        raiseOracleMismatch(fmt::format(
            "CAST round-trip oracle mismatch!\n"
            "{} rows fail an integer/Date String round-trip on table {}.\n"
            "Probe: {}",
            violations, tbl, probe), context, &fixture);
    }

    LOG_TRACE(logger, "CAST round-trip oracle passed");
    return true;
}

bool QueryOracleChecker::checkAggregateStateColumn(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_39): an AggregateFunction column stores the intermediate -State. States
    /// written with -State into an AggregatingMergeTree in separate parts, so that every key has several
    /// independent states, and read back with -Merge must equal the direct aggregate over the raw data;
    /// so must the single state per key after OPTIMIZE FINAL combines them. Exact aggregates only
    /// (sum over Int64, count) so combining states cannot differ by float rounding.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("aggstate", context);
    if (!fixture.valid())
        return false;

    const String raw = fixture.allocName("raw");
    const String amt = fixture.allocName("amt");
    if (!fixture.execute("CREATE TABLE " + raw + " (key UInt8, n UInt64, x Int64) ENGINE = MergeTree ORDER BY key"))
        return false;
    if (!fixture.execute("INSERT INTO " + raw + " SELECT number % 8, number, toInt64(number) * 3 - 400 FROM numbers(1000)"))
        return false;
    if (!fixture.execute(
            "CREATE TABLE " + amt + " (key UInt8, cs AggregateFunction(sum, Int64), cc AggregateFunction(count))"
            " ENGINE = AggregatingMergeTree ORDER BY key"))
        return false;
    /// The inserts split the raw rows by row range, not by key: every key gets a state from each, in separate parts.
    for (const char * range : {"n < 300", "n >= 300 AND n < 650", "n >= 650"})
        if (!fixture.execute(
                "INSERT INTO " + amt + " SELECT key, sumState(x), countState() FROM " + raw + " WHERE " + range + " GROUP BY key"))
            return false;

    /// The largest number of state rows a key has. Below 2 nothing is combined (the parts were merged already).
    const String max_states_query = "SELECT max(c) FROM (SELECT count() AS c FROM " + amt + " GROUP BY key)";
    auto has_multiple_states = [&]
    {
        auto value = OracleExec::executeScalar(max_states_query, fixture.context());
        if (!value || value->isNull())
            return false;
        try
        {
            return value->safeGet<UInt64>() >= 2;
        }
        catch (...)
        {
            /// Ok: fail-close: an unusable result means the precondition cannot be shown, so skip.
            return false;
        }
    };
    if (!has_multiple_states())
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "aggregate-state-column oracle: {} (states) vs {} (raw)", amt, raw);

    const String merge_query = "SELECT key, sumMerge(cs), countMerge(cc) FROM " + amt + " GROUP BY key";
    auto direct_rows_opt = OracleExec::executeRows(
        "SELECT key, sum(x), count() FROM " + raw + " GROUP BY key", fixture.context(), ResultShape::SortedBag);
    auto merge_rows_opt = OracleExec::executeRows(merge_query, fixture.context(), ResultShape::SortedBag);
    if (!merge_rows_opt || !direct_rows_opt)
        return false;
    /// Merges only reduce the state rows: if a key still has several, the read above combined them.
    if (!has_multiple_states())
        return false;

    auto compare = [&](const Rows & merge_rows, const char * stage)
    {
        if (OracleCompare::equal(merge_rows, *direct_rows_opt))
            return;
        raiseOracleMismatch(fmt::format(
            "aggregate-state-column oracle mismatch ({})!\n"
            "-Merge read of {} ({} rows) vs direct aggregate over {} ({} rows)\n{}",
            stage, amt, merge_rows.size(), raw, direct_rows_opt->size(),
            OracleCompare::diffSummary(merge_rows, *direct_rows_opt)), context, &fixture);
    };
    compare(*merge_rows_opt, "states combined at read time");

    /// OPTIMIZE FINAL combines the states of a key into one; the -Merge read must not change.
    if (fixture.execute("OPTIMIZE TABLE " + amt + " FINAL"))
    {
        auto optimized_rows_opt = OracleExec::executeRows(merge_query, fixture.context(), ResultShape::SortedBag);
        if (optimized_rows_opt)
            compare(*optimized_rows_opt, "states combined by OPTIMIZE FINAL");
    }

    LOG_TRACE(logger, "aggregate-state-column oracle passed");
    return true;
}

bool QueryOracleChecker::checkTupleSumming(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_38): a SummingMergeTree collapses rows sharing the ORDER BY key by
    /// summing each non-key column, including per-element for a Tuple value column (under the table
    /// setting allow_tuple_element_aggregation). A FINAL (query-time merged) read must equal an
    /// element-wise sum over the same rows flattened into a plain MergeTree. Integer elements only
    /// (exact). The FINAL here is in the oracle's OWN query, not the fuzzed query, so the global
    /// FINAL gate does not apply.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("tuplesum", context);
    if (!fixture.valid())
        return false;

    const String smt = fixture.allocName("smt");
    const String raw = fixture.allocName("raw");
    if (!fixture.execute(
            "CREATE TABLE " + smt + " (k UInt16, t Tuple(a Int64, b Int64), v Int64) ENGINE = SummingMergeTree"
            " ORDER BY k SETTINGS allow_tuple_element_aggregation = 1"))
        return false;
    if (!fixture.execute("CREATE TABLE " + raw + " (k UInt16, t1 Int64, t2 Int64, v Int64) ENGINE = MergeTree ORDER BY k"))
        return false;

    /// Three INSERT blocks -> three parts each side, forcing SummingMergeTree to collapse on FINAL.
    for (int block = 0; block < 3; ++block)
    {
        const String off = std::to_string(block * 300);
        const String smt_seed =
            "INSERT INTO " + smt + " SELECT number % 15, (toInt64(number % 7) - 3, toInt64(number % 5)), toInt64(number % 3)"
            " FROM numbers(" + off + ", 300)";
        const String raw_seed =
            "INSERT INTO " + raw + " SELECT number % 15, toInt64(number % 7) - 3, toInt64(number % 5), toInt64(number % 3)"
            " FROM numbers(" + off + ", 300)";
        if (!fixture.execute(smt_seed) || !fixture.execute(raw_seed))
            return false;
    }

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "tuple-summing oracle: {} FINAL vs recomputed from {}", smt, raw);

    auto smt_rows_opt = OracleExec::executeRows(
        "SELECT k, t.a, t.b, v FROM " + smt + " FINAL", fixture.context(), ResultShape::SortedBag);
    auto raw_rows_opt = OracleExec::executeRows(
        "SELECT k, sum(t1), sum(t2), sum(v) FROM " + raw + " GROUP BY k", fixture.context(), ResultShape::SortedBag);
    if (!smt_rows_opt || !raw_rows_opt)
        return false;

    if (!OracleCompare::equal(*smt_rows_opt, *raw_rows_opt))
    {
        raiseOracleMismatch(fmt::format(
            "tuple-summing oracle mismatch!\n"
            "SummingMergeTree {} FINAL ({} rows) vs recomputed sum over {} ({} rows)\n{}",
            smt, smt_rows_opt->size(), raw, raw_rows_opt->size(),
            OracleCompare::diffSummary(*smt_rows_opt, *raw_rows_opt)), context, &fixture);
    }

    LOG_TRACE(logger, "tuple-summing oracle passed");
    return true;
}

bool QueryOracleChecker::checkSchemaRoundtrip(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_45): a table's DDL must be an idempotent fixed point. Take SHOW
    /// CREATE of a feature-rich table, recreate a copy from that exact statement, and SHOW CREATE the
    /// copy: normalized (table name erased) the two DDL strings must be byte-identical. If
    /// re-parsing ClickHouse's own emitted DDL and re-serializing yields a different string, the
    /// metadata round-trip is lossy/non-deterministic — a real serialization bug.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("schemart", context);
    if (!fixture.valid())
        return false;

    const String t1 = fixture.allocName("a");
    const String t2 = fixture.allocName("b");

    if (!fixture.execute(
            "CREATE TABLE " + t1 + " (k UInt64, a Int64 CODEC(Delta, LZ4), s String CODEC(ZSTD), d Date,"
            " m Map(String, UInt32), INDEX ix a TYPE minmax GRANULARITY 3)"
            " ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (k, a)"))
        return false;

    /// Read the DDL without the UUID so the recreate cannot collide and the compare is name-only.
    const std::vector<std::pair<String, Field>> no_uuid{
        {"show_table_uuid_in_table_create_query_if_not_nil", Field(UInt64(0))}};

    auto ddl1_opt = OracleExec::executeScalar("SHOW CREATE TABLE " + t1, fixture.context(), no_uuid);
    if (!ddl1_opt || ddl1_opt->isNull())
        return false;
    String ddl1;
    try { ddl1 = ddl1_opt->safeGet<String>(); } catch (...) { return false; /* Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip. */ }

    /// Recreate t2 from t1's own DDL (only the table name changes).
    String create2 = ddl1;
    for (size_t pos = 0; (pos = create2.find(t1, pos)) != String::npos; pos += t2.size())
        create2.replace(pos, t1.size(), t2);
    if (!fixture.execute(create2))
        return false;

    auto ddl2_opt = OracleExec::executeScalar("SHOW CREATE TABLE " + t2, fixture.context(), no_uuid);
    if (!ddl2_opt || ddl2_opt->isNull())
        return false;
    String ddl2;
    try { ddl2 = ddl2_opt->safeGet<String>(); } catch (...) { return false; /* Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip. */ }

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "schema round-trip oracle: {} vs recreated {}", t1, t2);

    /// Normalize away the table identity (replace each table's own name with a placeholder).
    auto normalize = [](String s, const String & name)
    {
        for (size_t pos = 0; (pos = s.find(name, pos)) != String::npos; pos += 1)
            s.replace(pos, name.size(), "T");
        return s;
    };
    const String norm1 = normalize(ddl1, t1);
    const String norm2 = normalize(ddl2, t2);

    if (norm1 != norm2)
    {
        raiseOracleMismatch(fmt::format(
            "schema round-trip oracle mismatch!\n"
            "original DDL (normalized): {}\n"
            "recreated DDL (normalized): {}",
            norm1, norm2), context, &fixture);
    }

    LOG_TRACE(logger, "schema round-trip oracle passed");
    return true;
}

bool QueryOracleChecker::checkDeleteMutation(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded mutation oracle (task_40/41): DELETE removes exactly the rows where the predicate
    /// is true. Against a never-mutated snapshot, the surviving rows of a mutated table must equal
    /// the snapshot filtered by NOT p. The predicate is on a non-null Int64 column so 3-valued logic
    /// cannot make "survivors" ambiguous. OracleMutationLifecycle: snapshot -> mutate (synchronously)
    /// -> compare -> preserve-on-mismatch.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("del", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName("t");
    const String snap = fixture.allocName("snap");
    const String cols = " (k UInt64, g UInt8, v Int64) ENGINE = MergeTree ORDER BY k";
    if (!fixture.execute("CREATE TABLE " + t + cols) || !fixture.execute("CREATE TABLE " + snap + cols))
        return false;
    const String seed = " SELECT number, number % 8, toInt64(number) - 500 FROM numbers(1000)";
    if (!fixture.execute("INSERT INTO " + t + seed) || !fixture.execute("INSERT INTO " + snap + seed))
        return false;

    /// Apply the mutation synchronously so the read below sees the finished state.
    const std::vector<std::pair<String, Field>> sync{
        {"mutations_sync", Field(UInt64(2))}, {"alter_sync", Field(UInt64(2))}, {"lightweight_deletes_sync", Field(UInt64(2))}};
    if (!fixture.execute("DELETE FROM " + t + " WHERE v > 100", sync))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "DELETE-mutation oracle: {} vs snapshot {}", t, snap);

    auto actual_opt = OracleExec::executeRows("SELECT k, g, v FROM " + t, fixture.context(), ResultShape::SortedBag);
    auto expected_opt = OracleExec::executeRows("SELECT k, g, v FROM " + snap + " WHERE v <= 100", fixture.context(), ResultShape::SortedBag);
    if (!actual_opt || !expected_opt)
        return false;

    if (!OracleCompare::equal(*actual_opt, *expected_opt))
        raiseOracleMismatch(
            fmt::format(
                "DELETE-mutation oracle mismatch!\n"
                "after DELETE FROM {} WHERE v > 100 ({} rows) vs snapshot WHERE v <= 100 ({} rows)\n{}",
                t, actual_opt->size(), expected_opt->size(),
                OracleCompare::diffSummary(*actual_opt, *expected_opt)),
            context, &fixture);

    LOG_TRACE(logger, "DELETE-mutation oracle passed");
    return true;
}

bool QueryOracleChecker::checkUpdateMutation(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded mutation oracle (task_41/42): ALTER UPDATE x = e WHERE p sets x to e on rows where
    /// p is true and leaves x unchanged elsewhere. Against a never-mutated snapshot, the mutated table
    /// must equal the snapshot with the same transform applied: if(p, e, x). Deterministic integer
    /// expression (v + 10) so both the mutation and the expected side share identical arithmetic
    /// (incl. any overflow). Non-null p (g = 1).
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("upd", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName("t");
    const String snap = fixture.allocName("snap");
    const String cols = " (k UInt64, g UInt8, v Int64) ENGINE = MergeTree ORDER BY k";
    if (!fixture.execute("CREATE TABLE " + t + cols) || !fixture.execute("CREATE TABLE " + snap + cols))
        return false;
    const String seed = " SELECT number, number % 8, toInt64(number) - 500 FROM numbers(1000)";
    if (!fixture.execute("INSERT INTO " + t + seed) || !fixture.execute("INSERT INTO " + snap + seed))
        return false;

    const std::vector<std::pair<String, Field>> sync{
        {"mutations_sync", Field(UInt64(2))}, {"alter_sync", Field(UInt64(2))}};
    if (!fixture.execute("ALTER TABLE " + t + " UPDATE v = v + 10 WHERE g = 1", sync))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "UPDATE-mutation oracle: {} vs transformed snapshot {}", t, snap);

    auto actual_opt = OracleExec::executeRows("SELECT k, g, v FROM " + t, fixture.context(), ResultShape::SortedBag);
    auto expected_opt = OracleExec::executeRows(
        "SELECT k, g, if(g = 1, v + 10, v) FROM " + snap, fixture.context(), ResultShape::SortedBag);
    if (!actual_opt || !expected_opt)
        return false;

    if (!OracleCompare::equal(*actual_opt, *expected_opt))
        raiseOracleMismatch(
            fmt::format(
                "UPDATE-mutation oracle mismatch!\n"
                "after ALTER UPDATE v=v+10 WHERE g=1 on {} ({} rows) vs transformed snapshot ({} rows)\n{}",
                t, actual_opt->size(), expected_opt->size(),
                OracleCompare::diffSummary(*actual_opt, *expected_opt)),
            context, &fixture);

    LOG_TRACE(logger, "UPDATE-mutation oracle passed");
    return true;
}

bool QueryOracleChecker::checkMaterializeIndexInvariance(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded mutation oracle (task_40): a data-skipping index only prunes granules; adding one
    /// and materializing it must not change the data. After ADD INDEX + MATERIALIZE INDEX the table
    /// must equal a never-mutated snapshot; a difference is a real index-materialization / mutation
    /// bug.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("matidx", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName("t");
    const String snap = fixture.allocName("snap");
    const String cols = " (k UInt64, g UInt8, v Int64, s String) ENGINE = MergeTree ORDER BY k";
    if (!fixture.execute("CREATE TABLE " + t + cols) || !fixture.execute("CREATE TABLE " + snap + cols))
        return false;
    const String seed = " SELECT number, number % 8, toInt64(number) - 500, toString(number % 43) FROM numbers(1000)";
    if (!fixture.execute("INSERT INTO " + t + seed) || !fixture.execute("INSERT INTO " + snap + seed))
        return false;

    const std::vector<std::pair<String, Field>> sync{
        {"mutations_sync", Field(UInt64(2))}, {"alter_sync", Field(UInt64(2))}};
    if (!fixture.execute("ALTER TABLE " + t + " ADD INDEX ix v TYPE minmax GRANULARITY 1", sync))
        return false;
    if (!fixture.execute("ALTER TABLE " + t + " MATERIALIZE INDEX ix", sync))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "MATERIALIZE-INDEX invariance oracle: {} vs snapshot {}", t, snap);

    auto actual_opt = OracleExec::executeRows("SELECT k, g, v, s FROM " + t, fixture.context(), ResultShape::SortedBag);
    auto expected_opt = OracleExec::executeRows("SELECT k, g, v, s FROM " + snap, fixture.context(), ResultShape::SortedBag);
    if (!actual_opt || !expected_opt)
        return false;

    if (!OracleCompare::equal(*actual_opt, *expected_opt))
        raiseOracleMismatch(
            fmt::format(
                "MATERIALIZE-INDEX invariance oracle mismatch!\n"
                "after ADD INDEX + MATERIALIZE INDEX on {} ({} rows) vs snapshot ({} rows)\n{}",
                t, actual_opt->size(), expected_opt->size(),
                OracleCompare::diffSummary(*actual_opt, *expected_opt)),
            context, &fixture);

    LOG_TRACE(logger, "MATERIALIZE-INDEX invariance oracle passed");
    return true;
}

bool QueryOracleChecker::checkPredicateDeMorgan(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle: three-valued-logic identities that must hold for every row over Nullable
    /// data (each checked with IS NOT DISTINCT FROM so NULL==NULL counts as equal):
    ///   NOT(p AND q) == (NOT p) OR (NOT q)      (De Morgan, valid in Kleene 3VL)
    ///   NOT(p OR q)  == (NOT p) AND (NOT q)
    ///   (a < b) == (b > a), (a <= b) == (b >= a), (a = b) == (b = a)   (comparison symmetry)
    /// The probe counts violating rows across all identities; a non-zero count is a real bug.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("demorgan", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt64, a Nullable(Int64), b Nullable(Int64)) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number,"
            " if(number % 4 = 0, NULL, toInt64(number % 11) - 5),"
            " if(number % 5 = 0, NULL, toInt64(number % 11) - 5) FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "De-Morgan predicate oracle: {}", tbl);

    const String probe =
        "SELECT countIf(NOT ((NOT((a > 0) AND (b > 0))) IS NOT DISTINCT FROM (NOT(a > 0) OR NOT(b > 0))))"
        " + countIf(NOT ((NOT((a > 0) OR (b > 0))) IS NOT DISTINCT FROM (NOT(a > 0) AND NOT(b > 0))))"
        " + countIf(NOT ((a < b) IS NOT DISTINCT FROM (b > a)))"
        " + countIf(NOT ((a <= b) IS NOT DISTINCT FROM (b >= a)))"
        " + countIf(NOT ((a = b) IS NOT DISTINCT FROM (b = a)))"
        " FROM " + tbl;

    auto value = OracleExec::executeScalar(probe, fixture.context());
    if (!value || value->isNull())
        return false;
    UInt64 violations = 0;
    try { violations = value->safeGet<UInt64>(); } catch (...) { return false; /* Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip. */ }

    if (violations != 0)
        raiseOracleMismatch(
            fmt::format(
                "De-Morgan predicate oracle mismatch!\n"
                "{} rows violate a De Morgan / comparison-symmetry identity on table {}.\nProbe: {}",
                violations, tbl, probe),
            context, &fixture);

    LOG_TRACE(logger, "De-Morgan predicate oracle passed");
    return true;
}

bool QueryOracleChecker::checkArrayJoinIdentity(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_04): INNER ARRAY JOIN emits exactly one output row per element of the
    /// joined array (empty arrays contribute nothing), so over an array-joined table:
    ///   count()               == sum(length(arr))
    ///   sum(element)           == sum(arraySum(arr))
    /// A difference is a real ARRAY JOIN bug. Compared as one server-side boolean via scalar
    /// subqueries (typed-computation policy).
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("arrayjoin", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt64, arr Array(Int32)) ENGINE = MergeTree ORDER BY k"))
        return false;
    /// Varied array lengths including empty (number % 7 = 0).
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number,"
            " if(number % 7 = 0, emptyArrayInt32(), arrayMap(x -> toInt32(x) - 2, range(number % 5)))"
            " FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "ARRAY JOIN identity oracle: {}", tbl);

    const String probe =
        "SELECT ((SELECT count() FROM " + tbl + " ARRAY JOIN arr) IS NOT DISTINCT FROM (SELECT sum(length(arr)) FROM " + tbl + "))"
        " AND ((SELECT sum(e) FROM " + tbl + " ARRAY JOIN arr AS e) IS NOT DISTINCT FROM (SELECT sum(arraySum(arr)) FROM " + tbl + "))";

    auto value = OracleExec::executeScalar(probe, fixture.context());
    if (!value || value->isNull())
        return false;
    UInt64 ok = 0;
    try { ok = value->safeGet<UInt64>(); } catch (...) { return false; /* Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip. */ }

    if (ok != 1)
        raiseOracleMismatch(
            fmt::format(
                "ARRAY JOIN identity oracle mismatch!\n"
                "count()/sum over ARRAY JOIN disagrees with sum(length)/sum(arraySum) on table {}.\nProbe: {}",
                tbl, probe),
            context, &fixture);

    LOG_TRACE(logger, "ARRAY JOIN identity oracle passed");
    return true;
}

bool QueryOracleChecker::checkGroupingSetsEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_05): CUBE and ROLLUP are defined as GROUPING SETS expansions, so their
    /// result multisets must be identical to the explicit expansion:
    ///   GROUP BY CUBE(a,b)   == GROUP BY GROUPING SETS ((a,b),(a),(b),())
    ///   GROUP BY ROLLUP(a,b) == GROUP BY GROUPING SETS ((a,b),(a),())
    /// Exact integer aggregates only. A difference is a real grouping-modifier lowering bug.
    if (thread_local_rng() % 40 != 0)
        return false;

    OracleFixture fixture("groupmod", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (a UInt8, b UInt8, v Int64) ENGINE = MergeTree ORDER BY (a, b)"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number % 5, number % 3, toInt64(number) - 300 FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "grouping-set equivalence oracle: {}", tbl);

    const String proj = "SELECT a, b, sum(v), count() FROM " + tbl + " GROUP BY ";
    struct Pair { std::string_view modifier; std::string_view sets; };
    static constexpr std::array<Pair, 2> pairs = {{
        {"CUBE(a, b)", "GROUPING SETS ((a, b), (a), (b), ())"},
        {"ROLLUP(a, b)", "GROUPING SETS ((a, b), (a), ())"},
    }};
    for (const auto & p : pairs)
    {
        auto mod_opt = OracleExec::executeRows(proj + String(p.modifier), fixture.context(), ResultShape::SortedBag);
        auto sets_opt = OracleExec::executeRows(proj + String(p.sets), fixture.context(), ResultShape::SortedBag);
        if (!mod_opt || !sets_opt)
            return false;
        if (!OracleCompare::equal(*mod_opt, *sets_opt))
            raiseOracleMismatch(
                fmt::format(
                    "grouping-set equivalence oracle mismatch!\n"
                    "GROUP BY {} ({} rows) vs GROUP BY {} ({} rows) on {}\n{}",
                    p.modifier, mod_opt->size(), p.sets, sets_opt->size(), tbl,
                    OracleCompare::diffSummary(*mod_opt, *sets_opt)),
                context, &fixture);
    }

    LOG_TRACE(logger, "grouping-set equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkRowPolicyEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_44): a single PERMISSIVE row policy `USING p` on a table must make an
    /// unqualified read return exactly the rows that `WHERE p` returns without the policy. We compute
    /// the reference (WHERE p) and the full unfiltered read before creating the policy, create it, then
    /// read the now-filtered table. If the read is not actually filtered (the oracle context is not
    /// subject to the policy) we skip rather than raise — that keeps the oracle sound in any environment.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("rowpol", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (id UInt32, k UInt8, v Int64) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number, number % 7, toInt64(number) FROM numbers(500)"))
        return false;

    const String predicate = "k < 3";
    const String projection = "id, k, v";

    /// Reference (no policy yet) and the full unfiltered read.
    auto ref_opt = OracleExec::executeRows("SELECT " + projection + " FROM " + tbl + " WHERE " + predicate, fixture.context(), ResultShape::SortedBag);
    auto full_opt = OracleExec::executeRows("SELECT " + projection + " FROM " + tbl, fixture.context(), ResultShape::SortedBag);
    if (!ref_opt || !full_opt)
        return false;

    const String policy = "__oracle_rp_" + tbl.substr(std::string_view("__oracle_fx_").size());
    if (!fixture.createAuxiliary(
            "CREATE ROW POLICY " + policy + " ON " + tbl + " AS PERMISSIVE FOR SELECT USING " + predicate + " TO ALL",
            "DROP ROW POLICY IF EXISTS " + policy + " ON " + tbl))
        return false;

    auto filtered_opt = OracleExec::executeRows("SELECT " + projection + " FROM " + tbl, fixture.context(), ResultShape::SortedBag);
    if (!filtered_opt)
        return false;

    /// Soundness self-check: if the policy did not filter (read still returns every row while the
    /// reference is a strict subset), the oracle context is not subject to the policy — skip.
    if (filtered_opt->size() == full_opt->size() && ref_opt->size() < full_opt->size())
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "row-policy equivalence oracle: {} policy {}", tbl, policy);

    if (!OracleCompare::equal(*ref_opt, *filtered_opt))
        raiseOracleMismatch(
            fmt::format(
                "row-policy equivalence oracle mismatch!\n"
                "WHERE {} (no policy) returned {} rows, but SELECT under row policy USING {} returned {} rows on {}\n{}",
                predicate, ref_opt->size(), predicate, filtered_opt->size(), tbl,
                OracleCompare::diffSummary(*ref_opt, *filtered_opt)),
            context, &fixture);

    LOG_TRACE(logger, "row-policy equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkFinalMergeReplacing(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_01): a ReplacingMergeTree(ver) table read with FINAL keeps exactly the
    /// maximum-version row per sorting-key tuple, which equals the hand-written dedup
    /// argMax(v, ver) GROUP BY k. Versions are unique per row here, so argMax is deterministic and the
    /// relation is exact. A difference is a real FINAL dedup-correctness bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("finalmerge", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (k UInt32, v Int64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k"))
        return false;
    /// Three separate parts with overlapping keys and disjoint, unique version ranges (0..199,
    /// 10000..10199, 500..619) so the max version per key is unambiguous.
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number % 50, toInt64(number), number FROM numbers(200)"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number % 50, toInt64(number) + 1000, number + 10000 FROM numbers(200)"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number % 30, toInt64(number) + 5, number + 500 FROM numbers(120)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "FINAL-merge dedup oracle: {}", tbl);

    auto final_opt = OracleExec::executeRows("SELECT k, v FROM " + tbl + " FINAL", fixture.context(), ResultShape::SortedBag);
    auto ref_opt = OracleExec::executeRows("SELECT k, argMax(v, ver) FROM " + tbl + " GROUP BY k", fixture.context(), ResultShape::SortedBag);
    if (!final_opt || !ref_opt)
        return false;

    if (!OracleCompare::equal(*final_opt, *ref_opt))
        raiseOracleMismatch(
            fmt::format(
                "FINAL-merge dedup oracle mismatch!\n"
                "SELECT k, v FROM {} FINAL ({} rows) vs argMax(v, ver) GROUP BY k ({} rows)\n{}",
                tbl, final_opt->size(), ref_opt->size(),
                OracleCompare::diffSummary(*final_opt, *ref_opt)),
            context, &fixture);

    LOG_TRACE(logger, "FINAL-merge dedup oracle passed");
    return true;
}

bool QueryOracleChecker::checkWithFillGrid(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_02): with every real value lying on the fill grid and strictly inside
    /// [FROM, TO), ORDER BY x WITH FILL FROM f TO t STEP s must emit exactly the grid points
    /// {f, f+s, ..., t-s} in ascending order (real rows coincide with grid points; gaps are
    /// synthesised). Compared positionally (order-aware), unlike the sorted-multiset oracles.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("withfill", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (x Int64) ENGINE = MergeTree ORDER BY x"))
        return false;
    /// Real values 0, 6, 12, ..., 54 — all multiples of the step (3) and inside [0, 60).
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number * 6 FROM numbers(10)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "WITH FILL grid oracle: {}", tbl);

    /// Grid {0, 3, ..., 57} = 20 points; TO (60) is exclusive.
    auto actual_opt = OracleExec::executeRows(
        "SELECT x FROM " + tbl + " ORDER BY x WITH FILL FROM 0 TO 60 STEP 3", fixture.context(), ResultShape::Ordered);
    auto grid_opt = OracleExec::executeRows(
        "SELECT toInt64(number) * 3 FROM numbers(20) ORDER BY number", fixture.context(), ResultShape::Ordered);
    if (!actual_opt || !grid_opt)
        return false;

    if (!OracleCompare::equal(*actual_opt, *grid_opt))
        raiseOracleMismatch(
            fmt::format(
                "WITH FILL grid oracle mismatch!\n"
                "ORDER BY x WITH FILL FROM 0 TO 60 STEP 3 ({} rows) vs expected grid {{0,3,..,57}} ({} rows) on {}\n{}",
                actual_opt->size(), grid_opt->size(), tbl,
                OracleCompare::diffSummary(*actual_opt, *grid_opt)),
            context, &fixture);

    LOG_TRACE(logger, "WITH FILL grid oracle passed");
    return true;
}

bool QueryOracleChecker::checkPipeEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_16): pipe syntax is a pure syntactic re-rendering — the pipe form's AST
    /// is meant to be identical to the equivalent nested-subquery query — so a classic SELECT and its
    /// pipe rendering must return the same multiset. A divergence is a real pipe-parser/analyzer bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("pipe", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (a Int64, b Int64) ENGINE = MergeTree ORDER BY a"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number % 13, toInt64(number) FROM numbers(300)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "pipe equivalence oracle: {}", tbl);

    auto classic_opt = OracleExec::executeRows(
        "SELECT a, b FROM " + tbl + " WHERE a < 5", fixture.context(), ResultShape::SortedBag);
    auto pipe_opt = OracleExec::executeRows(
        "FROM " + tbl + " |> WHERE a < 5 |> SELECT a, b", fixture.context(), ResultShape::SortedBag);
    if (!classic_opt || !pipe_opt)
        return false;

    if (!OracleCompare::equal(*classic_opt, *pipe_opt))
        raiseOracleMismatch(
            fmt::format(
                "pipe equivalence oracle mismatch!\n"
                "classic SELECT ({} rows) vs pipe rendering ({} rows) on {}\n{}",
                classic_opt->size(), pipe_opt->size(), tbl,
                OracleCompare::diffSummary(*classic_opt, *pipe_opt)),
            context, &fixture);

    LOG_TRACE(logger, "pipe equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkDictGetVsJoin(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_34): dictGet/dictHas against a hashed dictionary must equal the
    /// equivalent lookup against the dictionary's own source table. If the dictionary cannot be
    /// created or loaded in this environment the oracle skips (fail-close).
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("dict", context);
    if (!fixture.valid())
        return false;

    const String src = fixture.allocName("src");
    if (!fixture.execute("CREATE TABLE " + src + " (id UInt64, val Int64) ENGINE = MergeTree ORDER BY id"))
        return false;
    /// Sparse key set (even ids only) so probe keys 0..99 include present and absent keys.
    if (!fixture.execute("INSERT INTO " + src + " SELECT number * 2, toInt64(number) + 7 FROM numbers(50)"))
        return false;

    const String dict = "__oracle_dict_" + src.substr(std::string_view("__oracle_fx_").size());
    if (!fixture.createAuxiliary(
            /// The source reads in a session of its own, with the settings profile of the user, and the settings
            /// of the dictionary on top: they keep it from wrapping (`select`, `filter`, ...) or truncating the load.
            "CREATE DICTIONARY " + dict + " (id UInt64, val Int64 DEFAULT -1) PRIMARY KEY id "
            "SOURCE(CLICKHOUSE(TABLE '" + src + "' DB currentDatabase())) LAYOUT(HASHED()) LIFETIME(0) "
            "SETTINGS(select = '', filter = '', order = '', sort = '', page = 0, limit = 0, offset = 0, "
            "additional_result_filter = '', use_query_cache = 0, "
            "max_rows_to_read = 0, max_bytes_to_read = 0, max_result_rows = 0, "
            "max_result_bytes = 0, read_overflow_mode = 'throw', result_overflow_mode = 'throw')",
            "DROP DICTIONARY IF EXISTS " + dict))
        return false;

    /// Anything else of the profile of the user that changes what the source reads (a row policy, a setting the
    /// dictionary does not name or the profile does not let it change) makes the dictionary hold other rows than
    /// the table: then the probe says nothing. The rows it holds are compared with the table, through the
    /// `dictionary` table function, which reads them without a lookup; a user who may not use table functions
    /// gets the number of rows compared only.
    /// The dictionary loads on its first lookup.
    if (!OracleExec::executeScalar("SELECT dictHas(" + dict + ", toUInt64(0))", fixture.context()))
        return false;
    const auto element_count = OracleExec::executeScalar(
        "SELECT element_count FROM system.dictionaries WHERE database = currentDatabase() AND name = '" + dict + "'",
        fixture.context());
    if (!element_count || *element_count != Field(UInt64(50)))
        return false;
    const String checksum = "SELECT count(), sum(cityHash64(id, val)) FROM ";
    const auto loaded = OracleExec::tryExecuteRows(checksum + "dictionary(" + dict + ")", fixture.context(), ResultShape::SortedBag);
    if (loaded.error_code != ErrorCodes::ACCESS_DENIED)
    {
        const auto source = OracleExec::executeRows(checksum + src, fixture.context(), ResultShape::SortedBag);
        if (!loaded.rows || !source || *loaded.rows != *source)
            return false;
    }

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "dictGet vs JOIN oracle: {} dict {}", src, dict);

    /// dictGet(...,'val',key) with declared default -1 == ifNull of the source lookup, defaulting to -1.
    auto dict_opt = OracleExec::executeRows(
        "SELECT k, dictGet(" + dict + ", 'val', k), dictHas(" + dict + ", k) "
        "FROM (SELECT number AS k FROM numbers(100))",
        fixture.context(), ResultShape::SortedBag);
    /// join_use_nulls=1 makes unmatched LEFT JOIN rows yield NULL (not the type default), so ifNull
    /// falls back to the declared dictionary default and IS NOT NULL reflects real presence.
    auto join_opt = OracleExec::executeRows(
        "SELECT k, ifNull(any(s.val), -1), toUInt8(any(s.id) IS NOT NULL) "
        "FROM (SELECT number AS k FROM numbers(100)) AS n "
        "ALL LEFT JOIN " + src + " AS s ON n.k = s.id GROUP BY k",
        fixture.context(), ResultShape::SortedBag, {{"join_use_nulls", Field(UInt64(1))}});
    if (!dict_opt || !join_opt)
        return false;

    if (!OracleCompare::equal(*dict_opt, *join_opt))
        raiseOracleMismatch(
            fmt::format(
                "dictGet vs JOIN oracle mismatch!\n"
                "dictGet/dictHas ({} rows) vs LEFT JOIN lookup ({} rows) on {} via {}\n{}",
                dict_opt->size(), join_opt->size(), src, dict,
                OracleCompare::diffSummary(*dict_opt, *join_opt)),
            context, &fixture);

    LOG_TRACE(logger, "dictGet vs JOIN oracle passed");
    return true;
}

bool QueryOracleChecker::checkMaterializedColumn(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_33 arm a): a MATERIALIZED column (computed at insert time) and an ALIAS
    /// column (computed at read time) must both equal recomputing their defining expression on every
    /// row. A divergence is a real materialized-column / alias-recomputation bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("matcol", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute(
            "CREATE TABLE " + tbl + " (a Int64, b Int64, "
            "m Int64 MATERIALIZED a * 2 + b, al Int64 ALIAS a + b) ENGINE = MergeTree ORDER BY a"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " (a, b) SELECT number % 17, toInt64(number) - 100 FROM numbers(400)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "materialized column oracle: {}", tbl);

    /// Count rows where the stored / aliased value disagrees with a fresh recomputation.
    auto viol_opt = OracleExec::executeRows(
        "SELECT countIf(m != a * 2 + b) + countIf(al != a + b) FROM " + tbl,
        fixture.context(), ResultShape::SortedBag);
    if (!viol_opt)
        return false;

    if (viol_opt->size() != 1 || (*viol_opt)[0] != "0")
        raiseOracleMismatch(
            fmt::format(
                "materialized column oracle mismatch!\n"
                "{} rows on {} disagree with the recomputed MATERIALIZED/ALIAS expression",
                viol_opt->empty() ? "?" : (*viol_opt)[0], tbl),
            context, &fixture);

    LOG_TRACE(logger, "materialized column oracle passed");
    return true;
}

bool QueryOracleChecker::checkAlterModifyWiden(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_41): a value-preserving `ALTER TABLE t MODIFY COLUMN c NewType` must
    /// equal an element-wise CAST of the pre-ALTER snapshot. We snapshot toInt64(c) BEFORE the ALTER,
    /// widen Int32 -> Int64 (lossless), then read c back — the two must be identical. A divergence is a
    /// real ALTER-MODIFY conversion bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("altermod", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (id UInt32, c Int32) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number, toInt32(number) - 500 FROM numbers(400)"))
        return false;

    /// Reference: the element-wise CAST to the widened type, computed on the pre-ALTER snapshot.
    auto ref_opt = OracleExec::executeRows("SELECT id, toInt64(c) FROM " + tbl, fixture.context(), ResultShape::SortedBag);
    if (!ref_opt)
        return false;

    /// Value-preserving widening (Int32 -> Int64). Synchronous so the read below sees the converted data.
    if (!fixture.execute(
            "ALTER TABLE " + tbl + " MODIFY COLUMN c Int64",
            {{"alter_sync", Field(UInt64(2))}, {"mutations_sync", Field(UInt64(2))}}))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "ALTER MODIFY widen oracle: {}", tbl);

    auto after_opt = OracleExec::executeRows("SELECT id, c FROM " + tbl, fixture.context(), ResultShape::SortedBag);
    if (!after_opt)
        return false;

    if (!OracleCompare::equal(*ref_opt, *after_opt))
        raiseOracleMismatch(
            fmt::format(
                "ALTER MODIFY widen oracle mismatch!\n"
                "toInt64(c) before ALTER ({} rows) vs c after MODIFY COLUMN c Int64 ({} rows) on {}\n{}",
                ref_opt->size(), after_opt->size(), tbl,
                OracleCompare::diffSummary(*ref_opt, *after_opt)),
            context, &fixture);

    LOG_TRACE(logger, "ALTER MODIFY widen oracle passed");
    return true;
}

bool QueryOracleChecker::checkLightweightUpdate(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_42): the lightweight (patch-part) UPDATE path must be semantically
    /// identical to the long-standing heavy ALTER UPDATE mutation. Three sound relations on twin
    /// tables seeded with identical data:
    ///   (1) lightweight(apply_patch_parts=1) == heavy ALTER UPDATE
    ///   (2) lightweight(apply_patch_parts=0) == the original pre-update seed
    ///   (3) OPTIMIZE FINAL materialization is a no-op on the applied (apply=1) result
    /// A divergence in any arm is a real patch-part correctness bug.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("lwupdate", context);
    if (!fixture.valid())
        return false;

    const String a = fixture.allocName("a");
    const String b = fixture.allocName("b");
    /// Lightweight updates require the materialized _block_number / _block_offset columns.
    /// A merge must not apply the patches to the base parts while the probe reads them as separate patches.
    if (!fixture.execute("CREATE TABLE " + a + " (id UInt32, v Int64) ENGINE = MergeTree ORDER BY id "
                         "SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0"))
        return false;
    if (!fixture.execute("CREATE TABLE " + b + " (id UInt32, v Int64) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute("INSERT INTO " + a + " SELECT number, toInt64(number) FROM numbers(500)"))
        return false;
    if (!fixture.execute("INSERT INTO " + b + " SELECT number, toInt64(number) FROM numbers(500)"))
        return false;

    /// Snapshot the original seed before any update.
    auto seed_opt = OracleExec::executeRows("SELECT id, v FROM " + a, fixture.context(), ResultShape::SortedBag);
    if (!seed_opt)
        return false;

    const String predicate = "id % 3 = 0";
    const String assignment = "v = v * 10";
    if (!fixture.execute("UPDATE " + a + " SET " + assignment + " WHERE " + predicate,
                         {{"enable_lightweight_update", Field(UInt64(1))}}))
        return false;
    if (!fixture.execute("ALTER TABLE " + b + " UPDATE " + assignment + " WHERE " + predicate,
                         {{"mutations_sync", Field(UInt64(2))}}))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "lightweight update oracle: {} vs {}", a, b);

    const std::vector<std::pair<String, Field>> apply1{{"apply_patch_parts", Field(UInt64(1))}};
    const std::vector<std::pair<String, Field>> apply0{{"apply_patch_parts", Field(UInt64(0))}};

    /// Arm 1: lightweight (patch applied) == heavy mutation.
    auto lw1_opt = OracleExec::executeRows("SELECT id, v FROM " + a, fixture.context(), ResultShape::SortedBag, apply1);
    auto heavy_opt = OracleExec::executeRows("SELECT id, v FROM " + b, fixture.context(), ResultShape::SortedBag);
    if (!lw1_opt || !heavy_opt)
        return false;
    if (!OracleCompare::equal(*lw1_opt, *heavy_opt))
        raiseOracleMismatch(
            fmt::format(
                "lightweight update oracle mismatch (lightweight vs heavy)!\n"
                "UPDATE with apply_patch_parts=1 ({} rows) vs ALTER UPDATE ({} rows) on {}/{}\n{}",
                lw1_opt->size(), heavy_opt->size(), a, b,
                OracleCompare::diffSummary(*lw1_opt, *heavy_opt)),
            context, &fixture);

    /// Arm 2: patch not applied == the original seed.
    auto lw0_opt = OracleExec::executeRows("SELECT id, v FROM " + a, fixture.context(), ResultShape::SortedBag, apply0);
    if (!lw0_opt)
        return false;
    if (!OracleCompare::equal(*lw0_opt, *seed_opt))
        raiseOracleMismatch(
            fmt::format(
                "lightweight update oracle mismatch (apply_patch_parts=0 not original)!\n"
                "apply_patch_parts=0 ({} rows) vs original seed ({} rows) on {}\n{}",
                lw0_opt->size(), seed_opt->size(), a,
                OracleCompare::diffSummary(*lw0_opt, *seed_opt)),
            context, &fixture);

    /// Arm 3: OPTIMIZE FINAL applies the patches to the base parts. Until now a merge must not apply them (the
    /// reads above see them as separate patches); from now it must, so that the base parts alone hold the update.
    if (!fixture.execute("ALTER TABLE " + a + " MODIFY SETTING apply_patches_on_merge = 1"))
        return true;
    /// An OPTIMIZE that merges nothing fails instead of passing: then the arm says nothing. A patch part may outlive
    /// the merge that applied it (patch parts are removed asynchronously), so the data decides, not the parts.
    if (!fixture.execute("OPTIMIZE TABLE " + a + " FINAL", {{"optimize_throw_if_noop", Field(UInt64(1))}}))
        return true;
    for (const auto & [apply, name] : {std::pair{apply1, "1"}, std::pair{apply0, "0"}})
    {
        auto post_opt = OracleExec::executeRows("SELECT id, v FROM " + a, fixture.context(), ResultShape::SortedBag, apply);
        if (!post_opt)
            return true;
        if (!OracleCompare::equal(*heavy_opt, *post_opt))
            raiseOracleMismatch(
                fmt::format(
                    "lightweight update oracle mismatch (materialization)!\n"
                    "ALTER UPDATE ({} rows) vs apply_patch_parts={} after OPTIMIZE FINAL applied the patches ({} rows) on {}/{}\n{}",
                    heavy_opt->size(), name, post_opt->size(), b, a, OracleCompare::diffSummary(*heavy_opt, *post_opt)),
                context, &fixture);
    }

    LOG_TRACE(logger, "lightweight update oracle passed");
    return true;
}

bool QueryOracleChecker::checkWindowEquivalence(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_03): two provably-equivalent window-frame spellings must return the
    /// identical per-row result.
    ///   A. default-frame explicitness — with ORDER BY over a unique key, the implicit default frame
    ///      equals the explicit RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
    ///   B. whole-partition frame-mode equivalence — a BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED
    ///      FOLLOWING frame covers the entire partition regardless of the ROWS/RANGE/GROUPS mode, so an
    ///      order-insensitive aggregate (sum/count) is identical across all three.
    /// A divergence is a real window-frame bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("window", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + tbl + " (id UInt32, k UInt8, x Int64) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute("INSERT INTO " + tbl + " SELECT number, number % 5, toInt64(number % 13) - 6 FROM numbers(500)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "window equivalence oracle: {}", tbl);

    /// Relation A: default frame == explicit RANGE UNBOUNDED PRECEDING .. CURRENT ROW (id is unique).
    auto def_opt = OracleExec::executeRows(
        "SELECT id, sum(x) OVER (PARTITION BY k ORDER BY id) FROM " + tbl, fixture.context(), ResultShape::SortedBag);
    auto exp_opt = OracleExec::executeRows(
        "SELECT id, sum(x) OVER (PARTITION BY k ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM " + tbl,
        fixture.context(), ResultShape::SortedBag);
    if (!def_opt || !exp_opt)
        return false;
    if (!OracleCompare::equal(*def_opt, *exp_opt))
        raiseOracleMismatch(
            fmt::format(
                "window equivalence oracle mismatch (default vs explicit default frame)!\n"
                "implicit default ({} rows) vs RANGE UNBOUNDED PRECEDING..CURRENT ROW ({} rows) on {}\n{}",
                def_opt->size(), exp_opt->size(), tbl,
                OracleCompare::diffSummary(*def_opt, *exp_opt)),
            context, &fixture);

    /// Relation B: whole-partition frame is identical across ROWS / RANGE / GROUPS modes.
    const String whole = " OVER (PARTITION BY k ORDER BY id %MODE% BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM " + tbl;
    auto make = [&](std::string_view mode)
    {
        String q = "SELECT id, sum(x)" + whole;
        const std::string tok = "%MODE%";
        q.replace(q.find(tok), tok.size(), mode);
        return OracleExec::executeRows(q, fixture.context(), ResultShape::SortedBag);
    };
    auto rows_opt = make("ROWS");
    auto range_opt = make("RANGE");
    auto groups_opt = make("GROUPS");
    if (!rows_opt || !range_opt || !groups_opt)
        return false;
    if (!OracleCompare::equal(*rows_opt, *range_opt))
        raiseOracleMismatch(
            fmt::format(
                "window equivalence oracle mismatch (whole-partition ROWS vs RANGE)!\n"
                "ROWS ({} rows) vs RANGE ({} rows) on {}\n{}",
                rows_opt->size(), range_opt->size(), tbl,
                OracleCompare::diffSummary(*rows_opt, *range_opt)),
            context, &fixture);
    if (!OracleCompare::equal(*rows_opt, *groups_opt))
        raiseOracleMismatch(
            fmt::format(
                "window equivalence oracle mismatch (whole-partition ROWS vs GROUPS)!\n"
                "ROWS ({} rows) vs GROUPS ({} rows) on {}\n{}",
                rows_opt->size(), groups_opt->size(), tbl,
                OracleCompare::diffSummary(*rows_opt, *groups_opt)),
            context, &fixture);

    LOG_TRACE(logger, "window equivalence oracle passed");
    return true;
}

bool QueryOracleChecker::checkJoinOrderSweep(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_14): the join-order optimizer and every physical join algorithm are
    /// result-preserving — they change which order tables are joined and how, never what rows come out.
    /// A three-way INNER JOIN run under a randomly chosen (join_algorithm, join-order-limit) variant
    /// must return the same row multiset as the default. A divergence is a real join-reordering or
    /// join-algorithm wrong-result bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("joinorder", context);
    if (!fixture.valid())
        return false;

    const String j1 = fixture.allocName("a");
    const String j2 = fixture.allocName("b");
    const String j3 = fixture.allocName("c");
    if (!fixture.execute("CREATE TABLE " + j1 + " (a UInt32, x Int64) ENGINE = MergeTree ORDER BY a")
        || !fixture.execute("CREATE TABLE " + j2 + " (a UInt32, y Int64) ENGINE = MergeTree ORDER BY a")
        || !fixture.execute("CREATE TABLE " + j3 + " (a UInt32, z Int64) ENGINE = MergeTree ORDER BY a"))
        return false;
    if (!fixture.execute("INSERT INTO " + j1 + " SELECT number % 80, toInt64(number) FROM numbers(400)")
        || !fixture.execute("INSERT INTO " + j2 + " SELECT number % 60, toInt64(number) + 1 FROM numbers(300)")
        || !fixture.execute("INSERT INTO " + j3 + " SELECT number % 40, toInt64(number) + 2 FROM numbers(200)"))
        return false;

    const String sql =
        "SELECT " + j1 + ".a, " + j1 + ".x, " + j2 + ".y, " + j3 + ".z FROM " + j1
        + " ALL INNER JOIN " + j2 + " ON " + j1 + ".a = " + j2 + ".a"
        + " ALL INNER JOIN " + j3 + " ON " + j2 + ".a = " + j3 + ".a";

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);

    static constexpr std::array<std::string_view, 5> algos = {
        "hash", "parallel_hash", "full_sorting_merge", "grace_hash", "partial_merge"};
    const std::string_view algo = algos[thread_local_rng() % algos.size()];
    const UInt64 jo_limit = (thread_local_rng() % 2) ? 0 : 100;
    LOG_TRACE(logger, "join-order sweep oracle ({}, join_order_limit={}): {}", algo, jo_limit, sql);

    auto ref_opt = OracleExec::executeRows(sql, fixture.context(), ResultShape::SortedBag);
    auto var_opt = OracleExec::executeRows(
        sql, fixture.context(), ResultShape::SortedBag,
        {{"join_algorithm", Field(String(algo))}, {"query_plan_optimize_join_order_limit", Field(jo_limit)}});
    if (!ref_opt || !var_opt)
        return false;

    if (!OracleCompare::equal(*ref_opt, *var_opt))
        raiseOracleMismatch(
            fmt::format(
                "join-order sweep oracle mismatch!\n"
                "default ({} rows) vs join_algorithm='{}', query_plan_optimize_join_order_limit={} ({} rows)\n{}\n{}",
                ref_opt->size(), algo, jo_limit, var_opt->size(), sql,
                OracleCompare::diffSummary(*ref_opt, *var_opt)),
            context, &fixture);

    LOG_TRACE(logger, "join-order sweep oracle passed");
    return true;
}

bool QueryOracleChecker::checkSequenceFunnel(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_37): three data-independent invariants of the sequence aggregates over
    /// a per-entity timestamped event list:
    ///   (1) windowFunnel is monotonic non-decreasing in its window w — a wider window can only match a
    ///       same-or-longer prefix (note: the empirically-correct direction; the SQLancer brief has it
    ///       inverted).
    ///   (2) windowFunnel's result lies in [0, k] for a k-condition chain.
    ///   (3) sequenceMatch(p) == (sequenceCount(p) >= 1).
    /// A violation of any is a real sequence-aggregate bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("seqfunnel", context);
    if (!fixture.valid())
        return false;

    const String ev = fixture.allocName();
    if (!fixture.execute(
            "CREATE TABLE " + ev + " (uid UInt32, ts DateTime, c1 UInt8, c2 UInt8, c3 UInt8) "
            "ENGINE = MergeTree ORDER BY (uid, ts)"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + ev + " SELECT number % 50, toDateTime('2020-01-01 00:00:00') + (number % 20), "
            "toUInt8(number % 2), toUInt8(number % 3 = 0), toUInt8(number % 5 = 0) FROM numbers(1000)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "sequence funnel oracle: {}", ev);

    /// Each probe returns a single scalar row: the number of per-entity violations, which must be 0.
    struct Probe { const char * name; std::string sql; };
    const std::vector<Probe> probes = {
        {"windowFunnel window-monotonicity",
         "SELECT countIf(big < small) FROM (SELECT uid, "
         "windowFunnel(3)(ts, c1 = 1, c2 = 1, c3 = 1) AS small, "
         "windowFunnel(100000)(ts, c1 = 1, c2 = 1, c3 = 1) AS big FROM " + ev + " GROUP BY uid)"},
        {"windowFunnel range [0,k]",
         "SELECT countIf(f < 0 OR f > 3) FROM (SELECT uid, "
         "windowFunnel(100)(ts, c1 = 1, c2 = 1, c3 = 1) AS f FROM " + ev + " GROUP BY uid)"},
        {"sequenceMatch == (sequenceCount >= 1)",
         "SELECT countIf(m != (c >= 1)) FROM (SELECT uid, "
         "sequenceMatch('(?1)(?2)')(ts, c1 = 1, c2 = 1) AS m, "
         "sequenceCount('(?1)(?2)')(ts, c1 = 1, c2 = 1) AS c FROM " + ev + " GROUP BY uid)"},
    };

    for (const auto & probe : probes)
    {
        auto viol_opt = OracleExec::executeRows(probe.sql, fixture.context(), ResultShape::SortedBag);
        if (!viol_opt)
            return false;
        if (viol_opt->size() != 1 || (*viol_opt)[0] != "0")
            raiseOracleMismatch(
                fmt::format(
                    "sequence funnel oracle mismatch ({})!\n"
                    "{} per-entity violations on {}\nprobe: {}",
                    probe.name, viol_opt->empty() ? "?" : (*viol_opt)[0], ev, probe.sql),
                context, &fixture);
    }

    LOG_TRACE(logger, "sequence funnel oracle passed");
    return true;
}

bool QueryOracleChecker::checkDynamicSubcolumn(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_36): reading a subcolumn of a composite value is, by definition,
    /// identical to extracting that component with the corresponding function — a pure syntactic-sugar
    /// identity in the type system. We use the stable composite types (Tuple/Array/Map/Nullable) and
    /// the verified extraction forms (NOT the SQLancer CAST form, which is documented-wrong). A
    /// divergence is a real subcolumn-resolution bug (cf. the Map-subcolumn getSubstreamPosition class).
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("subcol", context);
    if (!fixture.valid())
        return false;

    const String tbl = fixture.allocName();
    if (!fixture.execute(
            "CREATE TABLE " + tbl + " (id UInt32, tup Tuple(a Int64, b String), arr Array(Int64), "
            "m Map(String, Int64), n Nullable(Int64)) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + tbl + " SELECT number, (toInt64(number), toString(number * 2)), range(number % 5), "
            "map('k', toInt64(number), 'j', toInt64(number * 3)), if(number % 4 = 0, NULL, toInt64(number)) "
            "FROM numbers(300)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "composite subcolumn oracle: {}", tbl);

    /// The subcolumns read as subcolumns, against the extraction functions over the whole columns, in
    /// separate queries. With `optimize_functions_to_subcolumns` (on by default) `FunctionToSubcolumnsPass`
    /// rewrites the functions into the same subcolumn reads, so that side runs with it off.
    const String subcolumns_sql = "SELECT id, tup.a, tup.b, arr.size0, m.keys, m.values, n.null FROM " + tbl;
    const String functions_sql
        = "SELECT id, tupleElement(tup, 'a'), tupleElement(tup, 'b'), length(arr), mapKeys(m), mapValues(m), isNull(n) FROM " + tbl;
    auto subcolumns_opt = OracleExec::executeRows(subcolumns_sql, fixture.context(), ResultShape::SortedBag);
    auto functions_opt = OracleExec::executeRows(
        functions_sql, fixture.context(), ResultShape::SortedBag, {{"optimize_functions_to_subcolumns", Field(false)}});
    if (!subcolumns_opt || !functions_opt)
        return false;

    if (!OracleCompare::equal(*subcolumns_opt, *functions_opt))
        raiseOracleMismatch(
            fmt::format(
                "composite subcolumn oracle mismatch!\n"
                "subcolumn reads on {} disagree with the extraction functions over the whole columns\n"
                "Subcolumns: {}\nFunctions (optimize_functions_to_subcolumns = 0): {}\n{}",
                tbl, subcolumns_sql, functions_sql, OracleCompare::diffSummary(*subcolumns_opt, *functions_opt)),
            context, &fixture);

    LOG_TRACE(logger, "composite subcolumn oracle passed");
    return true;
}

bool QueryOracleChecker::checkViewTtlConsistency(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_33 arms b, c):
    ///   (b) MATERIALIZED VIEW consistency — a SummingMergeTree MV target, incrementally maintained
    ///       across inserts, must equal the ground truth recomputed by a full scan of the base.
    ///   (c) recompression-TTL result-invariance — a `TTL ... RECOMPRESS` merge changes storage
    ///       compression only, so OPTIMIZE FINAL must preserve every row. (Delete-TTL is NOT
    ///       result-invariant and is intentionally excluded.)
    /// A divergence in either arm is a real MV-maintenance or TTL-recompression bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("viewttl", context);
    if (!fixture.valid())
        return false;

    /// ---- Arm b: materialized-view consistency ----
    const String base = fixture.allocName("base");
    const String tgt = fixture.allocName("tgt");
    if (!fixture.execute("CREATE TABLE " + base + " (k UInt8, v Int64) ENGINE = MergeTree ORDER BY k"))
        return false;
    if (!fixture.execute("CREATE TABLE " + tgt + " (k UInt8, s Int64, c UInt64) ENGINE = SummingMergeTree ORDER BY k"))
        return false;
    const String mv = "__oracle_mv_" + base.substr(std::string_view("__oracle_fx_").size());
    if (!fixture.createAuxiliary(
            "CREATE MATERIALIZED VIEW " + mv + " TO " + tgt + " AS SELECT k, sum(v) AS s, count() AS c FROM " + base + " GROUP BY k",
            "DROP VIEW IF EXISTS " + mv))
        return false;
    /// Two inserts so the MV maintains state incrementally across parts.
    if (!fixture.execute("INSERT INTO " + base + " SELECT number % 8, toInt64(number) - 100 FROM numbers(400)"))
        return false;
    if (!fixture.execute("INSERT INTO " + base + " SELECT number % 8, toInt64(number) FROM numbers(250)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "view/TTL consistency oracle: {} / {} / {}", base, tgt, mv);

    auto mv_opt = OracleExec::executeRows("SELECT k, sum(s), sum(c) FROM " + tgt + " GROUP BY k", fixture.context(), ResultShape::SortedBag);
    auto gt_opt = OracleExec::executeRows("SELECT k, sum(v), count() FROM " + base + " GROUP BY k", fixture.context(), ResultShape::SortedBag);
    if (!mv_opt || !gt_opt)
        return false;
    if (!OracleCompare::equal(*mv_opt, *gt_opt))
        raiseOracleMismatch(
            fmt::format(
                "view/TTL consistency oracle mismatch (MV vs ground truth)!\n"
                "MV target ({} rows) vs recomputed from base ({} rows) on {}/{}\n{}",
                mv_opt->size(), gt_opt->size(), tgt, base,
                OracleCompare::diffSummary(*mv_opt, *gt_opt)),
            context, &fixture);

    /// ---- Arm c: recompression-TTL result-invariance ----
    const String rc = fixture.allocName("rc");
    if (!fixture.execute(
            "CREATE TABLE " + rc + " (id UInt32, d Date, v Int64) ENGINE = MergeTree ORDER BY id "
            "TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(3)) SETTINGS min_bytes_for_wide_part = 0"))
        return false;
    if (!fixture.execute("INSERT INTO " + rc + " SELECT number, today() - 10, toInt64(number) FROM numbers(500)"))
        return false;

    auto pre_opt = OracleExec::executeRows("SELECT id, v FROM " + rc, fixture.context(), ResultShape::SortedBag);
    if (!pre_opt)
        return false;
    if (!fixture.execute("OPTIMIZE TABLE " + rc + " FINAL"))
        return false;
    auto post_opt = OracleExec::executeRows("SELECT id, v FROM " + rc, fixture.context(), ResultShape::SortedBag);
    if (!post_opt)
        return false;
    if (!OracleCompare::equal(*pre_opt, *post_opt))
        raiseOracleMismatch(
            fmt::format(
                "view/TTL consistency oracle mismatch (recompression changed data)!\n"
                "before RECOMPRESS TTL merge ({} rows) vs after OPTIMIZE FINAL ({} rows) on {}\n{}",
                pre_opt->size(), post_opt->size(), rc,
                OracleCompare::diffSummary(*pre_opt, *post_opt)),
            context, &fixture);

    LOG_TRACE(logger, "view/TTL consistency oracle passed");
    return true;
}

bool QueryOracleChecker::checkCorrelatedSubquery(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_17): a correlated scalar subquery must equal its decorrelated JOIN form.
    ///   correlated:   SELECT id, (SELECT count() FROM u WHERE u.k = t.k) FROM t
    ///   decorrelated: SELECT t.id, cnt.c FROM t INNER JOIN (SELECT k, count() c FROM u GROUP BY k) cnt
    ///                 ON cnt.k = t.k
    /// The fixture seeds every t.k with matching u rows, so the INNER JOIN is total and the two forms
    /// are exactly equal. The correlated side runs under allow_experimental_correlated_subqueries=1;
    /// if the feature is unsupported the read returns nullopt and the oracle skips (fail-close). A
    /// divergence is a real decorrelation bug.
    if (thread_local_rng() % 50 != 0)
        return false;

    OracleFixture fixture("corrsub", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName("t");
    const String u = fixture.allocName("u");
    if (!fixture.execute("CREATE TABLE " + t + " (id UInt32, k UInt8) ENGINE = MergeTree ORDER BY id"))
        return false;
    if (!fixture.execute("CREATE TABLE " + u + " (k UInt8, w Int64) ENGINE = MergeTree ORDER BY k"))
        return false;
    /// t.k and u.k both span [0, 7], so every t row has matching u rows (INNER JOIN is total).
    if (!fixture.execute("INSERT INTO " + t + " SELECT number, number % 8 FROM numbers(200)"))
        return false;
    if (!fixture.execute("INSERT INTO " + u + " SELECT number % 8, toInt64(number) FROM numbers(160)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "correlated subquery oracle: {} / {}", t, u);

    auto corr_opt = OracleExec::executeRows(
        "SELECT id, (SELECT count() FROM " + u + " WHERE " + u + ".k = " + t + ".k) AS c FROM " + t,
        fixture.context(), ResultShape::SortedBag,
        {{"allow_experimental_correlated_subqueries", Field(UInt64(1))}});
    auto deco_opt = OracleExec::executeRows(
        "SELECT " + t + ".id, cnt.c FROM " + t
        + " ALL INNER JOIN (SELECT k, count() AS c FROM " + u + " GROUP BY k) AS cnt ON cnt.k = " + t + ".k",
        fixture.context(), ResultShape::SortedBag);
    if (!corr_opt || !deco_opt)
        return false;

    if (!OracleCompare::equal(*corr_opt, *deco_opt))
        raiseOracleMismatch(
            fmt::format(
                "correlated subquery oracle mismatch!\n"
                "correlated ({} rows) vs decorrelated JOIN ({} rows) on {}/{}\n{}",
                corr_opt->size(), deco_opt->size(), t, u,
                OracleCompare::diffSummary(*corr_opt, *deco_opt)),
            context, &fixture);

    LOG_TRACE(logger, "correlated subquery oracle passed");
    return true;
}

bool QueryOracleChecker::checkCardinalityMonotonicity(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_47, CERT technique): assert monotonic cardinality inequalities that must
    /// hold for ANY data. Unlike the equality oracles this catches row-count / restriction-monotonicity
    /// bugs (a filter dropping too many rows, a DISTINCT counting more than the total, etc.). Every probe
    /// must evaluate to 1; a 0 is a real cardinality bug.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("cert", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + t + " (a Int64, b UInt8) ENGINE = MergeTree ORDER BY a"))
        return false;
    if (!fixture.execute("INSERT INTO " + t + " SELECT toInt64(number % 37) - 18, toUInt8(number % 11) FROM numbers(600)"))
        return false;

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "cardinality monotonicity oracle: {}", t);

    struct Probe { const char * name; std::string sql; };
    const std::vector<Probe> probes = {
        {"count >= uniqExact(a)", "(SELECT count() FROM " + t + ") >= (SELECT uniqExact(a) FROM " + t + ")"},
        {"restriction never increases count", "(SELECT count() FROM " + t + " WHERE a > 0) <= (SELECT count() FROM " + t + ")"},
        {"AND restriction monotone", "(SELECT count() FROM " + t + " WHERE a > 0 AND b < 3) <= (SELECT count() FROM " + t + " WHERE a > 0)"},
        {"count(DISTINCT) <= count", "(SELECT count(DISTINCT a, b) FROM " + t + ") <= (SELECT count() FROM " + t + ")"},
        {"UNION ALL doubles count", "(SELECT count() FROM (SELECT * FROM " + t + " UNION ALL SELECT * FROM " + t + ")) = 2 * (SELECT count() FROM " + t + ")"},
        {"finer DISTINCT >= coarser", "(SELECT uniqExact(a) FROM " + t + ") <= (SELECT uniqExact(a, b) FROM " + t + ")"},
    };

    for (const auto & probe : probes)
    {
        auto ok_opt = OracleExec::executeRows("SELECT " + probe.sql, fixture.context(), ResultShape::SortedBag);
        if (!ok_opt)
            return false;
        if (ok_opt->size() != 1 || (*ok_opt)[0] != "1")
            raiseOracleMismatch(
                fmt::format(
                    "cardinality monotonicity oracle mismatch ({})!\n"
                    "probe returned {} (expected 1) on {}\nprobe: {}",
                    probe.name, ok_opt->empty() ? "?" : (*ok_opt)[0], t, probe.sql),
                context, &fixture);
    }

    LOG_TRACE(logger, "cardinality monotonicity oracle passed");
    return true;
}

bool QueryOracleChecker::checkPivotedContainment(const ASTSelectQuery &, const ContextMutablePtr & context)
{
    /// Self-seeded oracle (task_46, PQS technique): pick a real pivot row, build a conjunction of
    /// predicates each rectified to be TRUE for that pivot (via scalar subqueries reading the pivot's
    /// own values), and assert the pivot survives the filter. By construction every predicate holds for
    /// the pivot, so a correct filter MUST return it; if the rectified query drops the pivot, a
    /// predicate-construction / index-filtering bug dropped a row that had to be returned.
    if (thread_local_rng() % 45 != 0)
        return false;

    OracleFixture fixture("pqs", context);
    if (!fixture.valid())
        return false;

    const String t = fixture.allocName();
    if (!fixture.execute("CREATE TABLE " + t + " (id UInt32, a Int64, b Int64, g UInt8) ENGINE = MergeTree ORDER BY (g, id)"))
        return false;
    if (!fixture.execute(
            "INSERT INTO " + t + " SELECT number, toInt64(number % 50) - 25, toInt64(number * 7 % 40), toUInt8(number % 4) "
            "FROM numbers(300)"))
        return false;

    /// Pivot id in [10, 259] (present in the 300-row fixture); varied per invocation for coverage.
    const UInt64 pid = 10 + thread_local_rng() % 250;
    const String p = std::to_string(pid);

    ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleChecks);
    LOG_TRACE(logger, "pivot containment oracle: {} pivot id={}", t, pid);

    /// Every clause is rectified TRUE for the pivot via scalar subqueries over the pivot's own row.
    const String sub = " FROM " + t + " WHERE id = " + p + ")";
    const String where =
        "a <= (SELECT a" + sub + " AND a >= (SELECT a" + sub
        + " AND b != (SELECT b" + sub + " + 1"
        + " AND g = (SELECT g" + sub
        + " AND (a + b) <= (SELECT a + b" + sub
        + " AND modulo(id, 7) = (SELECT id % 7" + sub;

    auto hit_opt = OracleExec::executeRows(
        "SELECT count() FROM (SELECT id FROM " + t + " WHERE " + where + ") WHERE id = " + p,
        fixture.context(), ResultShape::SortedBag);
    if (!hit_opt)
        return false;

    if (hit_opt->size() != 1 || (*hit_opt)[0] != "1")
        raiseOracleMismatch(
            fmt::format(
                "pivot containment oracle mismatch!\n"
                "pivot id={} was dropped by a filter of predicates all rectified TRUE for it "
                "(containment count={}, expected 1) on {}\nWHERE {}",
                pid, hit_opt->empty() ? "?" : (*hit_opt)[0], t, where),
            context, &fixture);

    LOG_TRACE(logger, "pivot containment oracle passed");
    return true;
}

bool QueryOracleChecker::check(const ASTPtr & query_ast, const ContextMutablePtr & context)
{
    /// The oracle runs after the fuzzed query finished, so the context's
    /// process-list entry is already gone. `getProcessListElement` treats a
    /// set-but-expired pointer as a logical error, and some functions read it
    /// at create-time (e.g. `h3PolygonToCellsWithContainment`), which the
    /// gates reach through `FunctionFactory::tryGet` and the oracle queries
    /// through query analysis. Detach the dead pointer up front; oracle
    /// sub-queries are internal and are not registered in the process list.
    context->setProcessListElement({});

    const ASTSelectQuery * select = extractSimpleSelect(query_ast);
    if (!select)
    {
        LOG_TRACE(logger, "Oracle skip: not a simple SELECT");
        return false;
    }

    if (hasTruncatingInlineSettings(query_ast))
    {
        LOG_TRACE(logger, "Oracle skip: query carries truncating settings (read/result caps)");
        return false;
    }

    /// The oracles delete the top-level inline `SETTINGS` clause from their
    /// clones (see `stripOrderAndLimit`), which is only sound when every
    /// setting it carries is result-invariant. A semantic setting like
    /// `join_use_nulls` or `apply_mutations_on_fly` would make the oracle
    /// validate a different query than the one that actually succeeded.
    if (hasNonStrippableInlineSettings(query_ast))
    {
        LOG_TRACE(logger, "Oracle skip: query carries inline settings that cannot be stripped safely");
        return false;
    }

    if (hasNestedThreadSettings(query_ast, select->settings()))
    {
        LOG_TRACE(logger, "Oracle skip: query carries nested thread-count settings");
        return false;
    }

    /// An explicit `FORMAT ...` / `INTO OUTFILE` survives on the fuzzed AST
    /// (the fuzzer preserves `ASTQueryWithOutput::format_ast`), and
    /// `executeAndCollectSortedRows` relies on the default `TabSeparated` to
    /// parse rows. `setDefaultFormat` does NOT override an explicit format, so
    /// `FORMAT Null` would make every side an empty vector (vacuous pass) and
    /// `FORMAT Pretty`/`JSONEachRow` would compare serializer output instead of
    /// row values. Skip such queries — the oracle only reasons about rows.
    if (const auto * with_output = query_ast->as<ASTQueryWithOutput>())
    {
        if (with_output->format_ast || with_output->out_file)
        {
            LOG_TRACE(logger, "Oracle skip: explicit FORMAT / INTO OUTFILE (oracle compares TabSeparated rows)");
            return false;
        }
    }

    if (hasNonDeterministicJoinAnywhere(query_ast, context->getSettingsRef()[Setting::join_default_strictness]))
    {
        LOG_TRACE(logger, "Oracle skip: ASOF, ANY or SEMI JOIN (the matched row is plan-dependent)");
        return false;
    }

    if (hasWithFillAnywhere(query_ast))
    {
        LOG_TRACE(logger, "Oracle skip: ORDER BY ... WITH FILL (synthesises order-dependent rows)");
        return false;
    }

    /// WITH TOTALS / ROLLUP / CUBE / GROUPING SETS: the subtotal rows are not distributive over partitions, so
    /// only the oracles that run the identical text on both sides (`OracleTraits::grouping_modifiers`) take them.
    bool grouping_modifiers = hasGroupByTotalsModifierAnywhere(query_ast);

    /// The `final` setting makes `AutoFinalOnQueryPass` add `FINAL` to every table after the gates ran.
    if (usesFinalAnywhere(query_ast) || context->getSettingsRef()[Setting::final])
    {
        LOG_TRACE(logger, "Oracle skip: FINAL (dedup is not distributive over WHERE partitions)");
        return false;
    }

    if (hasRowLimitInDistributedPlan(query_ast, context))
    {
        LOG_TRACE(logger, "Oracle skip: LIMIT/OFFSET in a query run as a distributed plan");
        return false;
    }

    /// Resolve each referenced table's engine (including tables hidden inside
    /// subqueries / CTEs) and skip when any of them reads non-deterministically
    /// across the oracle's repeated reads — see `non_deterministic_table_engines`.
    if (referencesNonDeterministicEngineAnywhere(query_ast, context))
    {
        LOG_TRACE(logger, "Oracle skip: query reads from a Distributed or Buffer table");
        return false;
    }

    /// A view body and an `ALIAS` column expression are evaluated on every read,
    /// so a construct rejected when written in the query must be rejected when a
    /// name hides it too, or the oracle's reads observe different values.
    if (referencesUnscreenedDefinitionAnywhere(query_ast, context))
    {
        LOG_TRACE(logger, "Oracle skip: query reads a stored definition the gates reject");
        return false;
    }

    /// A `*` inside GROUP BY / HAVING re-expands over a different column set
    /// when an oracle wraps or re-projects the query, breaking key
    /// equivalence. (A bare top-level `SELECT *` or `count(*)` is fine — it
    /// expands over the same table on both sides — so only the grouping
    /// clauses are gated, not the SELECT list.)
    if ((select->groupBy() && containsAsterisk(select->groupBy()))
        || (select->having() && containsAsterisk(select->having())))
    {
        LOG_TRACE(logger, "Oracle skip: asterisk in GROUP BY / HAVING (context-sensitive expansion)");
        return false;
    }

    /// `GROUP BY ALL` is a grouping query whose grouping keys are only known
    /// after analysis (`select->groupBy()` is empty at the AST level). The
    /// per-oracle grouping guards test `select->groupBy()`, so without this
    /// top-level reject a `GROUP BY ALL` query would reach the non-grouping
    /// oracles (some of which mirror `isSafeForOracle` inline rather than
    /// calling it) and produce a false mismatch. See `isSafeForOracle`.
    if (select->group_by_all)
        grouping_modifiers = true;
    if (grouping_modifiers)
        LOG_TRACE(logger, "Oracle candidate for the identical-text oracles only: grouping modifier or GROUP BY ALL");

    /// `system.*` and `INFORMATION_SCHEMA.*` are non-deterministic snapshots
    /// of live server state; reading them twice (reference + rewrite) almost
    /// always shows drift in `processes`, `merges`, `metric_log`, etc.
    /// Reject the whole query at the gate to avoid spurious mismatches in
    /// every oracle.
    if (referencesNonDeterministicDatabase(*select, context->getCurrentDatabase())
        || referencesSystemDatabaseAnywhere(query_ast, context->getCurrentDatabase()))
    {
        LOG_TRACE(logger, "Oracle skip: query reads from system database");
        return false;
    }

    /// FROM clause is a subquery containing a UNION — see
    /// `fromContainsUnionSubquery` for why this can't be checked reliably.
    if (fromContainsUnionSubquery(*select))
    {
        LOG_TRACE(logger, "Oracle skip: FROM is a subquery containing UNION");
        return false;
    }

    /// Log which features the query has, to understand oracle coverage.
    LOG_TRACE(logger, "Oracle candidate: WHERE={} GROUP_BY={} HAVING={} DISTINCT={} agg={} PREWHERE={} LIMIT={} tables={}",
        select->where() != nullptr,
        select->groupBy() != nullptr,
        select->having() != nullptr,
        select->distinct,
        hasAggregates(*select),
        select->prewhere() != nullptr,
        select->limitLength() != nullptr,
        select->tables() != nullptr);

    bool any_check_performed = false;

    /// Dispatch over the ordered registry instead of a hand-written try/catch ladder, so adding an
    /// oracle is one registry line. A real mismatch is reported via `raiseOracleMismatch` (which
    /// annotates the active settings and preserves any fixture) and propagates, unless the data of
    /// a table the oracle read changed between its reads; a disconnected client
    /// (`QUERY_WAS_CANCELLED_BY_CLIENT`) stops the remaining oracles; any other execution error
    /// means the rewrite was not comparable on this query (e.g. a function the rewrite cannot
    /// analyse) and is swallowed so the remaining oracles still run.
    /// `ast_fuzzer_oracles` names the only oracles to run, by their profile events without the `ASTFuzzerOracle` prefix
    /// and the `Checks` suffix: a test of one oracle need not run the others, the self-seeded ones in particular.
    NameSet selected_oracles;
    for (const auto & selected : splitByComma(context->getSettingsRef()[Setting::ast_fuzzer_oracles].value))
        if (!selected.empty())
            selected_oracles.insert(selected);

    for (const auto & oracle : OracleRegistry::instance().oracles())
    {
        const auto & name = oracle->traits().name;
        if (!selected_oracles.empty() && !selected_oracles.contains(oracleSettingName(oracle->traits().event)))
            continue;
        if (grouping_modifiers && !oracle->traits().grouping_modifiers)
            continue;
        read_parts.clear();
        fixture_tables.clear();
        ScopedOracleReadObserver read_observer(
            [this](const std::string & sql, const ContextPtr & read_context) { recordReadParts(sql, read_context); });
        try
        {
            if (oracle->run(*this, *select, context))
                any_check_performed = true;
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::AST_FUZZER_ORACLE_MISMATCH)
            {
                /// A merge, insert or mutation between the reads means they compared different data.
                if (readPartsChanged(context))
                {
                    LOG_TRACE(logger, "{} oracle mismatch skipped: the data of a table it reads changed", name);
                    continue;
                }
                ProfileEvents::increment(ProfileEvents::ASTFuzzerOracleMismatches);
                throw;
            }
            if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
                throw;
            LOG_TRACE(logger, "{} oracle execution error (skipping): {}", name, e.message());
        }
        catch (...)
        {
            LOG_TRACE(logger, "{} oracle execution error (skipping): {}", name, getCurrentExceptionMessage(false));
        }
    }

    return any_check_performed;
}

}

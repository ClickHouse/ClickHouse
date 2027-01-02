#pragma once

#include <DataTypes/DataTypeObject.h>
#include <DataTypes/IDataType.h>

#include <algorithm>
#include <map>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <pcg-random/pcg_random.hpp>

#include <Core/Field.h>
#include <Core/Names.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IASTHash.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/NullsAction.h>
#include <Parsers/ParserInsertQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/randomSeed.h>


namespace DB
{

class ASTAlterCommand;
class ASTExpressionList;
class ASTColumns;
class ASTFunction;
class ASTIdentifier;
class ASTOrderByElement;
class ASTCreateQuery;
class ASTInsertQuery;
class ASTColumnDeclaration;
class ASTDropQuery;
class ASTDictionaryLayout;
class ASTFunctionWithKeyValueArguments;
class ASTIndexDeclaration;
class ASTProjectionDeclaration;
class ASTRefreshStrategy;
class ASTSQLSecurity;
class ASTSetQuery;
class ASTStorage;
struct ASTTableExpression;
struct ASTTableJoin;
struct ASTWindowDefinition;
class ASTWithElement;

class SettingsChanges;

/// All aggregate-function combinator suffixes ClickHouse recognises (see
/// `AggregateFunctionCombinatorFactory`). Shared between the fuzzer — which
/// applies the subset it can build valid arguments for — and
/// `QueryOracleChecker`, which strips suffixes to recognise the base aggregate
/// name behind fuzzer-produced chains like `first_valueOrNullDistinct`.
/// Combinator spelling is case-sensitive in ClickHouse (`sumIf` is valid,
/// `sumif` is not), so these stay PascalCase.
const Strings & aggregateCombinatorSuffixes();

/*
 * This is an AST-based query fuzzer that makes random modifications to query
 * AST, changing numbers, list of columns, functions, etc. It remembers part of
 * queries it fuzzed previously, and can substitute these parts to new fuzzed
 * queries, so you want to feed it a lot of queries to get some interesting mix
 * of them. Normally we feed SQL regression tests to it.
 */
class QueryFuzzer
{
public:
    explicit QueryFuzzer(pcg64 fuzz_rand_ = randomSeed(), std::ostream * out_stream_ = nullptr, std::ostream * debug_stream_ = nullptr)
        : seed(0)
        , fuzz_rand(fuzz_rand_)
        , out_stream(out_stream_)
        , debug_stream(debug_stream_)
    {
    }

    // This is the only function you have to call -- it will modify the passed
    // ASTPtr to point to new AST with some random changes.
    void fuzzMain(ASTPtr & ast);

    /// When true, reduce probability of structure-destroying mutations
    /// (removing GROUP BY, WHERE, converting to EXPLAIN) to preserve
    /// query structure for oracle correctness testing.
    bool oracle_mode = false;

    /// When false, the tables a fuzzed `CREATE` names are not used as targets of later queries.
    bool register_fuzzed_tables = true;

    /// The queries repeating `full_query` on the fuzzed copies of its table (or database)
    ASTs getQueriesForFuzzedTables(const IAST & ast, std::string_view full_query);
    ASTs getDropQueriesForFuzzedTables(const ASTDropQuery & drop_query);
    void notifyQueryFailed(ASTPtr ast);

    static bool isSuitableForFuzzing(const ASTCreateQuery & create);

    [[nodiscard]] UInt64 getSeed() const { return seed; }

    /// Returns the total number of accumulated AST fragments (column-like + table-like).
    [[nodiscard]] size_t getAccumulatedStateSize() const { return column_like.size() + table_like.size(); }

    /// Returns query parameters collected/generated during the last fuzzMain() call.
    /// Callers should pass these to the execution context via setQueryParameters().
    [[nodiscard]] const NameToNameMap & getLastQueryParameters() const { return last_query_parameters; }

    void setSeed(const UInt64 new_seed)
    {
        seed = new_seed;
        fuzz_rand = pcg64(seed);
    }

    /// When measuring performance, sometimes change settings
    void getRandomSettings(SettingsChanges & settings_changes);

    /// Whether to run an `INSERT` once more as it is, as a client retry does, to exercise insert deduplication
    [[nodiscard]] bool shouldRetryInsert() { return fuzz_rand() % 10 == 0; }

private:
    template <typename Parser>
    MutableASTPtr tryParseQueryForFuzzedTables(const std::string_view & full_query)
    {
        String message;
        const char * pos = full_query.data();
        const char * end = full_query.data() + full_query.size();

        if constexpr (std::is_same_v<Parser, ParserInsertQuery>)
        {
            Parser p(end, false);
            return tryParseQuery(
                p,
                pos,
                end,
                message,
                false,
                "",
                false,
                DBMS_DEFAULT_MAX_QUERY_SIZE,
                DBMS_DEFAULT_MAX_PARSER_DEPTH,
                DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
                true);
        }
        else
        {
            Parser p;
            return tryParseQuery(
                p,
                pos,
                end,
                message,
                false,
                "",
                false,
                DBMS_DEFAULT_MAX_QUERY_SIZE,
                DBMS_DEFAULT_MAX_PARSER_DEPTH,
                DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
                true);
        }
    }

public:
    template <typename ParsedAST, typename Parser>
    ASTs getQueriesForFuzzedTables(const std::string_view & full_query)
    {
        auto parsed_query = tryParseQueryForFuzzedTables<Parser>(full_query);
        if (!parsed_query)
            return {};

        const auto * query_ast = parsed_query->template as<ParsedAST>();
        if (!query_ast || !query_ast->table)
            return {};

        auto table_name = query_ast->getTable();
        auto it = original_table_name_to_fuzzed.find(table_name);
        if (it == original_table_name_to_fuzzed.end())
            return {};

        ASTs queries;
        for (const auto & fuzzed_name : it->second)
        {
            /// Parse query from scratch for each table instead of clone,
            /// to store proper pointers to inlined data,
            /// which are not copied during clone.
            auto query = tryParseQueryForFuzzedTables<Parser>(full_query);
            if (!query)
                continue;
            auto * fuzzed_ast = query->template as<ParsedAST>();
            if (!fuzzed_ast)
                continue;
            fuzzed_ast->setTable(fuzzed_name);
            queries.emplace_back(std::move(query));
        }

        return queries;
    }

private:
    UInt64 seed;
    pcg64 fuzz_rand;

    std::ostream * out_stream = nullptr;
    std::ostream * debug_stream = nullptr;

    // We add elements to expression lists with fixed probability. Some elements
    // are so large, that the expected number of elements we add to them is
    // one or higher, hence this process might never finish. Put some limit on the
    // total depth of AST to prevent this.
    // This field is reset for each fuzzMain() call.
    size_t current_ast_depth = 0;

    // Depth of SELECT-query nesting while fuzzing (1 = inside the outermost
    // `ASTSelectQuery`). Unlike `current_ast_depth`, this counts only SELECT
    // nodes, so the oracle-mode guards can reliably recognise the topmost
    // query — a plain SELECT is wrapped in `ASTSelectWithUnionQuery` and an
    // expression list, putting the real top-level SELECT at AST depth 3.
    // Maintained by a `ScopedIncrement` in the `ASTSelectQuery` branch of
    // `fuzz`, which spans the recursion into the SELECT's children.
    size_t current_select_nesting = 0;

    // Used to track added tables in join clauses
    uint32_t alias_counter = 0;

    // Similar to current_ast_depth, this is a limit on some measure of query size or number of
    // steps we take. Without it, with small probability, query size may explode even when depth is
    // limited. In particular, array lengths and depths in fuzzField() were seen to do that:
    // https://github.com/ClickHouse/ClickHouse/issues/77408
    //
    // I don't fully understand how this happens, but my impression is that recursive random
    // generators like this just generally tend to produce size distribution with heavy tail.
    // Maybe if the query size/depth/some-other-property reaches some critical mass, each recursive
    // call on average causes more than one additional recursive call (e.g. by copying a huge subtree
    // with some small-but-not-tiny probability), so the expected number of calls becomes infinite.
    // Despite infinite expected tree size, the p99 size may still be moderate
    // (see e.g. "St. Petersburg lottery"), so the failures can be rare in practice.
    //
    // (What does "infinite expected value" mean in practice? Suppose you keep generating more and
    //  more values and averaging them. If the expected value is finite, the average will be
    //  converging to it. If the expected value is infinite, the average will keep growing without
    //  bound.)
    size_t iteration_count = 0;
    static constexpr size_t iteration_limit = 500000;

    // These arrays hold parts of queries that we can substitute into the query
    // we are currently fuzzing. We add some part from each new query we are asked
    // to fuzz, and keep this state between queries, so the fuzzing output becomes
    // more interesting over time, as the queries mix.
    // The hash tables are used for collection, and the vectors are used for random access.
    std::unordered_map<std::string, ASTPtr> column_like_map;
    std::vector<std::pair<std::string, ASTPtr>> column_like, colids;

    std::unordered_map<std::string, ASTPtr> table_like_map;
    std::vector<std::pair<std::string, ASTPtr>> table_like;

    // Some debug fields for detecting problematic ASTs with loops.
    // These are reset for each fuzzMain call.
    // The map keeps a reference to every visited node instead of only its address: fuzzing
    // legitimately drops parts of the query (a column list replaced by an inferred one, a dropped
    // constraint or projection, a key clause removed from a storage definition), and once a visited
    // node is destroyed the allocator is free to hand its address to a node created later, which
    // would look exactly like a loop. Holding the node alive makes the address unique for the whole
    // fuzzMain call, so pointer identity is a valid answer to "have I visited this node before".
    std::unordered_map<const IAST *, ASTPtr> debug_visited_nodes;
    ASTPtr * debug_top_ast = nullptr;

    std::unordered_map<std::string, std::unordered_set<std::string>> original_table_name_to_fuzzed;
    std::unordered_map<std::string, size_t> index_of_fuzzed_table;
    std::set<IASTHash> created_tables_hashes;

    /// Populated by fuzzMain(): name → string-serialized value for every {name:type} param in the fuzzed query.
    NameToNameMap last_query_parameters;
    /// Counter for generating unique injected parameter names (fuzz_param_0, fuzz_param_1, ...).
    uint32_t param_counter = 0;
    static constexpr uint32_t max_query_parameters = 10;

    // Various helper functions follow, normally you shouldn't have to call them.
    Field getRandomField(int type);
    /// A `(key, value)` tuple, the element type of `Map`
    Field getRandomMapEntry();
    Field fuzzField(Field field);
    MutableASTPtr getRandomColumnLike();
    const ASTIdentifier * getRandomColumnIdentifier();
    String getRandomColumnName();
    /// Builds a fuzzed asterisk/matcher (`*`, `* LIKE/ILIKE '<pattern>'`, `table.*`, `COLUMNS(...)`),
    /// optionally with column transformers, exercising the parser path added in
    /// https://github.com/ClickHouse/ClickHouse/pull/104569.
    ASTPtr makeFuzzedAsteriskLikeMatcher();
    /// Builds an `ASTColumnsTransformerList` with fuzzed `APPLY` / `EXCEPT` / `REPLACE` transformers.
    ASTPtr makeFuzzedColumnTransformers();
    /// Builds a reference to a virtual column (`_part`, `_row_exists`, `_path`, ...),
    /// occasionally qualified with a known table name.
    ASTPtr makeFuzzedVirtualColumn();
    /// Builds the string literal naming a data part that `OPTIMIZE ... DRY RUN PARTS` and the
    /// `PART` forms of `ALTER` take.
    ASTPtr makeFuzzedPartName();
    ASTPtr getRandomExpressionList(size_t nproj);
    DataTypePtr fuzzDataType(DataTypePtr type);
    /// Fuzz every element of a type list in place. Returns true if any element changed.
    bool fuzzDataTypes(DataTypes & types);
    /// Rebuild an Array/Tuple/Variant with its children fuzzed; nullptr for anything else.
    DataTypePtr fuzzContainerChildren(const DataTypePtr & type);
    /// Wrap or replace a type without touching its children; safe for a custom-named leaf alias.
    DataTypePtr fuzzTypeWrapping(const DataTypePtr & type);
    /// Every registered geo alias name, read out of Geometry's Variant storage.
    static const std::unordered_set<String> & geoAliasNames();
    /// Interchangeable aggregate names by arity, shared with the data-type fuzzing unit.
    static const std::map<size_t, Strings> & swapAggregateNames();
    /// Swap an aggregate's name for a compatible candidate of the same arity.
    bool fuzzAggregateName(String & name, size_t nargs);
    /// Fuzz an aggregate's literal parameters in place. Returns true if changed.
    bool fuzzAggregateParameters(Array & parameters);
    DataTypePtr getRandomType();
    /// A random QBit with a valid element type and a dimension/stride pair satisfying the type's invariants.
    DataTypePtr makeRandomQBit();
    /// Mutate a JSON `SKIP` path list. Replacements stay identifier-shaped so the type still parses.
    std::unordered_set<String> fuzzObjectPathsToSkip(std::unordered_set<String> paths_to_skip);
    /// Mutate a JSON `SKIP REGEXP` list. Replacements are RE2-compilable, which the type requires.
    std::vector<String> fuzzObjectPathRegexpsToSkip(std::vector<String> path_regexps_to_skip);
    /// A JSON Object with the given typed paths / SKIP lists and randomized numeric parameters. A source
    /// limit, when given, is what an unfired randomization keeps.
    DataTypePtr makeRandomObject(
        DataTypeObject::TypedPathsMap typed_paths = {},
        std::unordered_set<String> paths_to_skip = {},
        std::vector<String> path_regexps_to_skip = {},
        std::optional<size_t> source_max_dynamic_paths = std::nullopt,
        std::optional<size_t> source_max_dynamic_types = std::nullopt,
        std::unordered_set<String> shared_typed_paths = {});
    /// An (Simple)AggregateFunction re-validated via the factory; nullptr if the aggregate rejects the
    /// arguments or the emitted name does not reparse. version is the one parsed from the source AST.
    DataTypePtr makeAggregateFunctionType(
        const String & name,
        const DataTypes & argument_types,
        const Array & parameters,
        bool simple,
        std::optional<size_t> version = std::nullopt);
    /// A DateTime / DateTime64, occasionally with an explicit valid timezone.
    DataTypePtr makeRandomDateTime();
    DataTypePtr makeRandomDateTime64(UInt32 scale);
    void fuzzJoinType(ASTTableJoin * table_join);
    void fuzzOrderByElement(ASTOrderByElement * elem);
    void fuzzOrderByList(IAST * ast, size_t nproj);
    void fuzzColumnLikeExpressionList(IAST * ast);
    NullsAction fuzzNullsAction(NullsAction action);
    void fuzzWindowFrame(ASTWindowDefinition & def);
    void fuzzWindowDefinition(ASTWindowDefinition & def);
    void fuzzCreateQuery(ASTCreateQuery & create);
    void fuzzOnCluster(IAST & ast);
    void fuzzRefreshStrategy(ASTRefreshStrategy & strategy, bool allow_incremental);
    void fuzzSQLSecurity(ASTSQLSecurity & sql_security);
    void fuzzTableStorage(ASTStorage & storage, ASTColumns * columns_list);
    void fuzzExplainQuery(ASTExplainQuery & explain);
    ASTExplainQuery::ExplainKind fuzzExplainKind(ASTExplainQuery::ExplainKind kind = ASTExplainQuery::ExplainKind::QueryPipeline);
    void fuzzExplainSettings(ASTSetQuery & settings_ast, ASTExplainQuery::ExplainKind kind);
    void fuzzCodecFunction(ASTFunction & codec_fn, bool always = false);
    void fuzzColumnDeclaration(ASTColumnDeclaration & column);
    void fuzzColumnDeclarationList(ASTExpressionList & columns);
    /// The `CODEC <path> (...)` entries of a column list, added to a list that has none.
    void fuzzCodecDeclarations(ASTColumns & columns_list);
    /// Point a codec target at a subcolumn inside it, or at its parent.
    void fuzzCodecTarget(String & name);
    ASTPtr makeTextIndexTokenizer();
    String makeTextTokenizerArgument();
    void fuzzIndexDeclaration(ASTIndexDeclaration & index);
    void fuzzIndexDeclarationList(ASTExpressionList & indices);
    void fuzzProjectionDeclaration(ASTProjectionDeclaration & projection);
    void fuzzProjectionDeclarationList(ASTExpressionList & projections);
    void fuzzProjectionWithSettings(ASTProjectionDeclaration & projection);
    String pickFuzzedTableName(const String & full_name);
    void fuzzTableName(ASTTableExpression & table);

    /// Point a statement that names an existing table at one of its live `__fuzz_N` clones, so the
    /// rewritten definitions are exercised outside a `FROM` too. Takes any node exposing the
    /// `table` / `getTable` / `setTable` trio; `setTable` re-registers the child, so there is
    /// nothing else to keep in sync.
    template <typename Query>
    void fuzzTableName(Query & query)
    {
        if (!query.table || fuzz_rand() % 3 == 0)
            return;

        const auto new_table_name = pickFuzzedTableName(query.getTable());
        if (!new_table_name.empty())
            query.setTable(new_table_name);
    }

    void fuzzTableFunctionName(ASTPtr & table_function);
    void fuzzClusterFunctionArguments(ASTFunction & fn);
    void fuzzStorageArguments(ASTFunction & fn, ASTSetQuery * engine_settings);
    String fuzzStructure(const String & structure);
    String fuzzHivePath(String path);
    String fuzzQueryText(const String & text, bool is_expression);
    MutableASTPtr makeScalarSubquery(ASTPtr expr);
    void fuzzDictionaryLayout(ASTDictionaryLayout & layout);
    void fuzzDictionarySource(ASTFunctionWithKeyValueArguments & source);
    void addQueueSettings(SettingsChanges & changes, bool on_s3);
    void addMemorySettings(SettingsChanges & changes);
    void fuzzExistingEngineParameters(ASTStorage & storage);
    void fuzzProxyDatabaseEngine(ASTStorage & storage);
    void fuzzStorageDatabaseEngine(ASTStorage & storage);
    void fuzzMergeFunctionArguments(ASTFunction & fn);
    String makeFuzzedLikePattern();
    String makeBraceExpansion();
    String makeRemoteHostDescriptor(bool secure);
    ASTPtr makeShardingKey();
    boost::intrusive_ptr<ASTFunction> makeLoopbackTableFunction(const ASTs & args);
    void wrapTableAsDistributed(ASTTableExpression & table);
    void callTableAsParameterizedView(ASTTableExpression & table);
    void wrapTableAsMerge(ASTTableExpression & table);
    void replaceTableExpressionWithFunction(ASTTableExpression & table, ASTPtr replaced, MutableASTPtr wrapped);
    ASTPtr fuzzLiteralUnderExpressionList(ASTPtr child);
    ASTPtr reverseLiteralFuzzing(ASTPtr child);
    void fuzzExpressionList(ASTExpressionList & expr_list);
    ASTPtr fuzzPredicate(const ASTPtr & pred, int negProb);
    MutableASTPtr setIdentifierAliasOrNot(const MutableASTPtr & exp);
    ASTPtr addJoinClause();
    ASTPtr addArrayJoinClause();
    ASTPtr generatePredicate();
    void addOrReplacePredicate(ASTSelectQuery * sel, ASTSelectQuery::Expression expr);
    void fuzzKeyColumns(ASTWithElement & with_elem);
    void addStreamTimeAttribute(ASTSelectQuery & select);
    void fuzzMandatoryPredicate(ASTPtr & predicate, ASTs & children);
    void fuzzAssignments(ASTs & assignments);
    void swapDeleteUpdate(ASTAlterCommand & command);
    ASTPtr fuzzMutationForm(MutableASTPtr alter);
    void fuzz(ASTs & asts);
    void fuzz(ASTPtr & ast);
    void fuzzChildrenWithAlias(IAST & parent, ASTPtr & aliased_member);
    void fuzzChildrenAndUpdatePointers(IAST & parent);
    String nextFuzzedTableName(const String & full_name);
    void collectFuzzInfoMain(ASTPtr ast);
    void addTableLike(ASTPtr ast);
    void addColumnLike(ASTPtr ast);
    void collectFuzzInfoRecurse(ASTPtr ast);
    String generateParamValue();
    ASTPtr makeQueryParameter(const String & type, const String & value);
    ASTPtr makeLimitExpression(const Field & value);
    MutableASTPtr makeParameterizedIdentifier(const ASTIdentifier & ident);
    void checkIterationLimit();

    void extractPredicates(const ASTPtr & node, ASTs & predicates, const std::string & op, int negProb);
    ASTPtr permutePredicateClause(const ASTPtr & predicate, int negProb);

    /// Reshape a declaration list - reorder it, and drop one of several entries - then fuzz the
    /// declarations that survive. Dropping the last one is never worth it: an empty list puts the
    /// whole feature out of reach for every later iteration over the same corpus.
    template <typename ASTDeclaration, typename FuzzDeclaration>
    void fuzzDeclarationList(ASTs & declarations, FuzzDeclaration && fuzz_declaration)
    {
        if (declarations.size() > 1 && fuzz_rand() % 5 == 0)
            std::shuffle(declarations.begin(), declarations.end(), fuzz_rand);

        if (declarations.size() > 1 && fuzz_rand() % 10 == 0)
            declarations.erase(declarations.begin() + fuzz_rand() % declarations.size());

        for (auto & declaration_ast : declarations)
            if (auto * declaration = declaration_ast->assumeMutableRef().as<ASTDeclaration>())
                fuzz_declaration(*declaration, declaration_ast);
    }

    template <typename Container>
    const auto & pickRandomly(pcg64 & rand, const Container & container)
    {
        chassert(!container.empty());
        std::uniform_int_distribution<size_t> d{0, container.size() - 1};
        auto it = container.begin();
        std::advance(it, d(rand));

        if constexpr (requires { it->first; })
            return it->first;
        else
            return *it;
    }
};

}

#include <Interpreters/Cache/QueryResultCache.h>

#include <Interpreters/Cache/QueryResultCacheOnDisk.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Columns/IColumn.h>
#include <Common/ProfileEvents.h>
#include <Common/iota.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/TTLCachePolicy.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>
#include <future>
#include <base/defines.h> /// chassert
#include <base/scope_guard.h>

#include <numeric>

namespace ProfileEvents
{
    extern const Event QueryCacheHits;
    extern const Event QueryCacheMisses;
    extern const Event QueryCacheWaits;
    extern const Event QueryCacheOnDiskHits;
    extern const Event QueryCacheOnDiskMisses;
    extern const Event QueryCacheOnDiskReadBytes;
    extern const Event QueryCacheAgeSeconds;
    extern const Event QueryCacheReadRows;
    extern const Event QueryCacheReadBytes;
    extern const Event QueryCacheWrittenRows;
    extern const Event QueryCacheWrittenBytes;
}

namespace CurrentMetrics
{
    extern const Metric QueryCacheBytes;
    extern const Metric QueryCacheEntries;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_positional_arguments;
    extern const SettingsBool enable_writes_to_query_cache;
    extern const SettingsBool enable_reads_from_query_cache;
    extern const SettingsBool extremes;
    extern const SettingsString obfuscate_seed;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsQueryResultCacheNondeterministicFunctionHandling query_cache_nondeterministic_function_handling;
    extern const SettingsQueryResultCacheSystemTableHandling query_cache_system_table_handling;
    extern const SettingsSeconds query_cache_herd_wait_timeout;
    extern const SettingsMilliseconds query_cache_min_query_duration;
    extern const SettingsUInt64 query_cache_min_query_runs;
    extern const SettingsString query_cache_on_disk_cache_name;
    extern const SettingsBool query_cache_share_between_users;
    extern const SettingsString query_cache_tag;
}

namespace FailPoints
{
    extern const char query_result_cache_before_buffer[];
}

namespace ErrorCodes
{
    extern const int QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS;
    extern const int QUERY_CACHE_USED_WITH_SYSTEM_TABLE;
}

namespace
{

struct HasNonDeterministicFunctionsMatcher
{
    struct Data
    {
        const ContextPtr context;
        bool has_non_deterministic_functions = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_non_deterministic_functions)
            return;

        if (const auto * function = node->as<ASTFunction>(); function && !canBeUserDefinedSQLFunctionCall(*function))
        {
            visitFunction(function->name, data, /*can_be_user_defined_sql_function_call=*/ false);
            return;
        }

        if (const auto * select = node->as<ASTSelectQuery>(); select && select->shuffle)
        {
            data.has_non_deterministic_functions = true;
            return;
        }

        if (const auto * function = node->as<ASTFunction>())
        {
            if (!isFunctionComposition(*function))
                visitFunction(function->name, data);
        }
        /// The function of `APPLY(f)` is a name in the transformer, as the name of a function is in `ASTFunction`:
        /// there is no node of this function among the children. The function of `APPLY(x -> f(x))` is.
        else if (const auto * apply = node->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
            visitFunction(apply->func_name, data);
    }

    static void visitFunction(const String & name, Data & data, bool can_be_user_defined_sql_function_call = true)
    {
        /// The `eval` table function hides its real query inside an opaque string argument, so the
        /// generated query cannot be inspected here. Treat it as non-deterministic (and, in
        /// HasSystemTablesMatcher, as touching a system table) to keep such queries out of the cache,
        /// e.g. `eval('SELECT now()')` must not be cached as if it were deterministic.
        if (name == "eval")
        {
            data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto func = FunctionFactory::instance().tryGet(name, data.context))
        {
            if (!func->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto udf_sql = can_be_user_defined_sql_function_call ? UserDefinedSQLFunctionFactory::instance().tryGet(name) : nullptr)
        {
            /// Driver-created executable functions are also persisted in the SQL-object storage,
            /// but their determinism is described by the generated executable UDF configuration checked below.
            if (!udf_sql->as<ASTCreateFunctionWithDriverQuery>())
            {
                /// ClickHouse currently doesn't know if SQL-based UDFs are deterministic or not. We must assume they are non-deterministic.
                data.has_non_deterministic_functions = true;
                return;
            }
        }
        if (const auto is_deterministic = UserDefinedExecutableFunctionFactory::tryGetIsDeterministic(name, data.context))
        {
            if (!*is_deterministic)
                data.has_non_deterministic_functions = true;
            return;
        }
    }
};

struct HasSystemTablesMatcher
{
    struct Data
    {
        const ContextPtr context;
        bool has_system_tables = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_system_tables)
            return;

        String database_table; /// or whatever else we get, e.g. just a table

        /// SELECT [...] FROM <table>
        if (const auto * table_identifier = node->as<ASTTableIdentifier>())
        {
            database_table = table_identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, <table>)
        else if (const auto * identifier = node->as<ASTIdentifier>())
        {
            database_table = identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, '<table>')
        /// This SQL syntax is quite common but we need to be careful. A naive attempt to cast 'node' to an ASTLiteral will be too general
        /// and introduce false positives in queries like
        ///     'SELECT * FROM users WHERE name = 'system.metrics' SETTINGS use_query_cache = true;'
        /// Therefore, make sure we are really in `clusterAllReplicas`. EXPLAIN AST for
        ///     'SELECT * FROM clusterAllReplicas('default', system.one) SETTINGS use_query_cache = 1'
        /// returns:
        ///     [...]
        ///     Function clusterAllReplicas (children 1)
        ///       ExpressionList (children 2)
        ///         Literal 'test_shard_localhost'
        ///         Literal 'system.one'
        ///     [...]
        else if (const auto * function = node->as<ASTFunction>())
        {
            /// See HasNonDeterministicFunctionsMatcher: the query behind `eval` is opaque here, so
            /// conservatively assume it may read a system table (e.g. `eval('SELECT * FROM system.processes')`).
            if (function->name == "eval")
            {
                data.has_system_tables = true;
                return;
            }
            if (function->name == "clusterAllReplicas")
            {
                const ASTs & function_children = function->children;
                if (!function_children.empty())
                {
                    if (const auto * expression_list = function_children[0]->as<ASTExpressionList>())
                    {
                        const ASTs & expression_list_children = expression_list->children;
                        if (expression_list_children.size() >= 2)
                        {
                            if (const auto * literal = expression_list_children[1]->as<ASTLiteral>())
                            {
                                const auto & value = literal->value;
                                database_table = fieldToString(value);
                            }
                        }
                    }
                }
            }
        }

        Tokens tokens(database_table.c_str(), database_table.c_str() + database_table.size(), /*max_query_size*/ 2048, /*skip_insignificant*/ true);
        IParser::Pos pos(tokens, /*max_depth*/ 42, /*max_backtracks*/ 42);
        Expected expected;
        String database;
        String table;
        bool successfully_parsed = parseDatabaseAndTableName(pos, expected, database, table);
        if (successfully_parsed)
            if (DatabaseCatalog::isPredefinedDatabase(database))
                data.has_system_tables = true;
    }
};

using HasNonDeterministicFunctionsVisitor = InDepthNodeVisitor<HasNonDeterministicFunctionsMatcher, true>;
using HasSystemTablesVisitor = InDepthNodeVisitor<HasSystemTablesMatcher, true>;

}

/// Returns the context a (sub)query runs with after its query-level `SETTINGS` clause has been applied
/// to `context`, in the same way as `applyQueryLevelSettings` in `QueryTreeBuilder` does when it builds
/// the context of the nested query. The whole clause is replayed, not only `obfuscate_seed`: other
/// settings decide whether the seed assignment is allowed at all - e.g. `readonly = 1` before it makes
/// the constraints drop it - and `profile` can change the seed too.
static ContextPtr applyQueryLevelSettings(const ASTPtr & settings_ast, const ContextPtr & context)
{
    const auto * set_query = settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr;
    if (!set_query || (set_query->changes.empty() && set_query->default_settings.empty()))
        return context;

    auto updated_context = Context::createCopy(context);
    updated_context->applyNestedQuerySettingsClamped(set_query->changes, set_query->default_settings);
    return updated_context;
}

/// The `obfuscate` table function with an empty seed derives a fresh random seed per execution
/// (see `ObfuscateStep`), so its result is non-deterministic and must not be cached. A non-empty
/// `obfuscate_seed` makes the output reproducible and therefore cacheable. The setting can be
/// overridden by the SETTINGS clause of any enclosing (sub)query, and that override is what the
/// table function effectively runs with, so track the effective value while descending into the AST.
static bool hasNonDeterministicObfuscate(const ASTPtr & node, ContextPtr context)
{
    if (!node)
        return false;

    /// A query-level `SETTINGS` clause governs the whole (sub)query it belongs to, including the
    /// parts of the AST that syntactically precede it, so it has to be applied before descending
    /// into the children. There are three places that can carry it:
    ///  - `ASTQueryWithOutput::settings_ast` - the top-level query, including the form after `FORMAT`;
    ///  - `ASTSelectQuery::settings()` - a plain `SELECT`;
    ///  - the *last* arm of a `UNION` - in every nested position the parser leaves a trailing
    ///    union-level clause there instead of filling `settings_ast`. After
    ///    `SelectIntersectExceptQueryVisitor` has normalized the arms, the same carrier can be nested
    ///    into `ASTSelectIntersectExceptQuery` nodes (see `ASTSelectIntersectExceptQuery::getTrailingSettings`),
    ///    and it governs every node on the way to it.
    if (const auto * query_with_output = node->as<ASTQueryWithOutput>())
        context = applyQueryLevelSettings(query_with_output->settings_ast, context);

    if (const auto * select_with_union = node->as<ASTSelectWithUnionQuery>())
    {
        const auto & arms = select_with_union->list_of_selects->children;
        if (!arms.empty())
            context = applyQueryLevelSettings(ASTSelectIntersectExceptQuery::getTrailingSettings(arms.back()), context);
    }

    /// Check the intersect/except node before the plain-select check: it inherits `ASTSelectQuery`,
    /// but its query-level clause lives on its last operand, not on the node itself.
    if (const auto * intersect_except = node->as<ASTSelectIntersectExceptQuery>())
    {
        const auto & operands = intersect_except->children;
        if (!operands.empty())
            context = applyQueryLevelSettings(ASTSelectIntersectExceptQuery::getTrailingSettings(operands.back()), context);
    }

    if (const auto * select = node->as<ASTSelectQuery>())
        context = applyQueryLevelSettings(select->settings(), context);

    if (const auto * function = node->as<ASTFunction>())
        if (function->name == "obfuscate" && context->getSettingsRef()[Setting::obfuscate_seed].value.empty())
            return true;

    for (const auto & child : node->children)
        if (hasNonDeterministicObfuscate(child, context))
            return true;

    return false;
}

/// Does AST contain non-deterministic functions like rand() and now()?
static bool astContainsNonDeterministicFunctions(ASTPtr ast, ContextPtr context)
{
    HasNonDeterministicFunctionsMatcher::Data finder_data{context};
    HasNonDeterministicFunctionsVisitor(finder_data).visit(ast);
    return finder_data.has_non_deterministic_functions
        || hasNonDeterministicObfuscate(ast, context);
}

/// Does AST contain system tables like "system.processes"?
static bool astContainsSystemTables(ASTPtr ast, ContextPtr context)
{
    HasSystemTablesMatcher::Data finder_data{context};
    HasSystemTablesVisitor(finder_data).visit(ast);
    return finder_data.has_system_tables;
}

bool canWriteToQueryResultCacheInMemory(ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::enable_writes_to_query_cache])
        return false;
    QueryResultCachePtr query_result_cache = context->getQueryResultCache();
    return query_result_cache && query_result_cache->canStoreEntries();
}

bool canWriteToQueryResultCacheOnDisk(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    if (!on_disk_cache || !on_disk_cache->writesEnabled())
        return false;
    QueryResultCachePtr query_result_cache = context->getQueryResultCache();
    return query_result_cache && query_result_cache->entrySizeLimitsAllowEntries();
}

bool hasQueryResultCacheWriteBackend(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    /// Judge both backends by what can actually receive a write, not by the raw settings: an in-memory cache with zero limits
    /// (e.g. in `clickhouse-local`) or a configured but unavailable on-disk backend (e.g. a filesystem cache which is not initialized
    /// yet), or a maximum entry size of 0, never stores anything, so it must not trigger the checks which protect against storing
    /// wrong results.
    return canWriteToQueryResultCacheInMemory(context) || canWriteToQueryResultCacheOnDisk(context, on_disk_cache);
}

bool checkCanWriteQueryResultCache(ASTPtr ast, ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache, bool skip_context_check)
{
    const Settings & settings = context->getSettingsRef();

    if ((skip_context_check || context->getCanUseQueryResultCache()) && hasQueryResultCacheWriteBackend(context, on_disk_cache))
    {
        const bool ast_contains_nondeterministic_functions = astContainsNonDeterministicFunctions(ast, context);
        const bool ast_contains_system_tables = astContainsSystemTables(ast, context);

        const QueryResultCacheNondeterministicFunctionHandling nondeterministic_function_handling
            = settings[Setting::query_cache_nondeterministic_function_handling];
        const QueryResultCacheSystemTableHandling system_table_handling = settings[Setting::query_cache_system_table_handling];

        if (ast_contains_nondeterministic_functions && nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Throw)
            throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS,
                "The query result was not cached because the query contains a non-deterministic function."
                " Use setting `query_cache_nondeterministic_function_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");

        if (ast_contains_system_tables && system_table_handling == QueryResultCacheSystemTableHandling::Throw)
            throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_SYSTEM_TABLE,
                "The query result was not cached because the query contains a system table."
                " Use setting `query_cache_system_table_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");

        if ((!ast_contains_nondeterministic_functions || nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Save)
            && (!ast_contains_system_tables || system_table_handling == QueryResultCacheSystemTableHandling::Save))
            return true;
    }

    return false;
}

namespace
{

bool isQueryResultCacheRelatedSetting(const String & setting_name)
{
    return (setting_name.starts_with("query_cache_")
            || setting_name.ends_with("_query_cache")
            /// covers `enable_reads_from_query_cache_on_disk` and `enable_writes_to_query_cache_on_disk`
            || setting_name.starts_with("enable_reads_from_query_cache")
            || setting_name.starts_with("enable_writes_to_query_cache"))
        && setting_name != "query_cache_tag";
}

/// Some additional settings are set for subqueries, they don't affect the result of SELECT queries,
/// however with them similar subqueries can sometimes mismatch, so ignore this settings.
bool isSubquerySpecificSetting(const String & setting_name)
{
    return setting_name == "use_structure_from_insertion_table_in_table_functions";
}

bool settingDoesNotAffectQueryResultCache(const String & setting_name)
{
    return setting_name == "log_comment"
        /// As of today, the output format settings only affect the final output.
        /// However, it should be taken with caution - we should not use these settings in deterministic SQL functions.
        || setting_name.starts_with("output_format_")
        /// This setting is used to tune the server response, but does not affect the query behavior.
        /// An example why it should not affect query caching:
        /// - if you run a query as usual, and then run the same query with asking the server
        /// for Content-Disposition: attachment to download the result.
        || setting_name == "http_response_headers";
}

bool isSettingIgnoredInQueryResultCache(const String & setting_name)
{
    return isQueryResultCacheRelatedSetting(setting_name) || settingDoesNotAffectQueryResultCache(setting_name) || isSubquerySpecificSetting(setting_name);
}

class RemoveQueryResultCacheSettingsMatcher
{
public:
    struct Data {};

    static bool needChildVisit(ASTPtr &, const ASTPtr &) { return true; }

    static void visit(ASTPtr & ast, Data &)
    {
        auto remove_query_cache_settings = [](ASTSetQuery * set_clause)
        {
            chassert(!set_clause->is_standalone);

            auto is_query_cache_related_setting = [](const auto & change)
            {
                return isSettingIgnoredInQueryResultCache(change.name);
            };

            std::erase_if(set_clause->changes, is_query_cache_related_setting);

            /// `SETTINGS x = DEFAULT` resets are stored separately in `default_settings`, but a reset
            /// can target a query-cache-related setting just as well (e.g. `query_cache_ttl = DEFAULT`,
            /// `log_comment = DEFAULT`). Normalize them with the same predicate, otherwise the reset would
            /// keep a non-empty SETTINGS clause and hash differently from the equivalent query without it.
            std::erase_if(set_clause->default_settings, [](const String & name) { return isSettingIgnoredInQueryResultCache(name); });
        };

        if (auto * select_clause = ast->as<ASTSelectQuery>())
        {
            if (auto select_settings = select_clause->settings())
            {
                auto* set_clause = select_settings->as<ASTSetQuery>();

                remove_query_cache_settings(set_clause);

                /// Remove SETTINGS clause completely if it is empty
                /// E.g. SELECT 1 SETTINGS use_query_cache = true
                /// and SET use_query_cache = true; SELECT 1;
                /// will match.
                /// `default_settings` (i.e. `SETTINGS x = DEFAULT`) is normalized above too, so any reset
                /// that survives targets a setting which does affect the result and must remain part of the
                /// cache key (see `ASTSetQuery::updateTreeHashImpl`).
                if (set_clause->changes.empty() && set_clause->default_settings.empty() && set_clause->query_parameters.empty())
                    select_clause->setExpression(ASTSelectQuery::Expression::SETTINGS, {});
            }
        }
        else
        {
            /// Output options don't affect the cached data, as we do caching on a result block level.
            ASTQueryWithOutput::resetOutputASTIfExist(*ast);
        }
    }


};

using RemoveQueryResultCacheSettingsVisitor = InDepthNodeVisitor<RemoveQueryResultCacheSettingsMatcher, true>;

/// Consider
///   (1) SET use_query_cache = true;
///       SELECT expensiveComputation(...) SETTINGS max_threads = 64, query_cache_ttl = 300;
///       SET use_query_cache = false;
/// and
///   (2) SELECT expensiveComputation(...) SETTINGS max_threads = 64, use_query_cache = true;
///
/// The SELECT queries in (1) and (2) are basically the same and the user expects that the second invocation is served from the query
/// cache. However, query results are indexed by their query ASTs and therefore no result will be found. Insert and retrieval behave overall
/// more natural if settings related to the query result cache are erased from the AST key. Note that at this point the settings themselves
/// have been parsed already, they are not lost or discarded.
ASTPtr removeQueryResultCacheSettings(ASTPtr ast)
{
    RemoveQueryResultCacheSettingsMatcher::Data visitor_data;
    RemoveQueryResultCacheSettingsVisitor(visitor_data).visit(ast);

    return ast;
}

/// The Analyzer/Planner generates synthetic table aliases of the exact form `__table<N>`
/// (see `createUniqueAliasesIfNecessary.cpp`), where `N` is a non-empty sequence of digits.
/// Only strip aliases that match this exact pattern, otherwise user-visible identifiers
/// like `__table_prod` could be confused with a planner-generated alias and rewritten,
/// which would let unrelated queries collide in the subquery cache.
bool isPlannerGeneratedTableAlias(std::string_view name)
{
    constexpr std::string_view prefix = "__table";
    if (!name.starts_with(prefix))
        return false;
    auto suffix = name.substr(prefix.size());
    if (suffix.empty())
        return false;
    for (char c : suffix)
    {
        if (c < '0' || c > '9')
            return false;
    }
    return true;
}

class RemoveTableAliasMatcher
{
public:
    struct Data {};

    static bool needChildVisit(ASTPtr &, const ASTPtr &) { return true; }

    static void visit(ASTPtr & ast, Data &)
    {
        if (auto * table_identifier = ast->as<ASTTableIdentifier>())
        {
            if (isPlannerGeneratedTableAlias(table_identifier->alias))
                table_identifier->setAlias("");
        }
        else if (auto * identifier = ast->as<ASTIdentifier>())
        {
            if (identifier->compound() && isPlannerGeneratedTableAlias(identifier->name_parts[0]))
            {
                /// Preserve every component after the planner alias, so identifiers like
                /// `__table1.nested.field` are normalized to `nested.field`, not just `nested`.
                std::vector<String> trimmed_parts(identifier->name_parts.begin() + 1, identifier->name_parts.end());
                auto new_identifier = make_intrusive<ASTIdentifier>(std::move(trimmed_parts));
                new_identifier->setAlias(identifier->tryGetAlias());
                ast = std::move(new_identifier);
            }
        }
        else if (auto * function = ast->as<ASTFunction>())
        {
            if (isPlannerGeneratedTableAlias(function->alias))
                function->setAlias("");
        }
    }
};

using RemoveTableAliasVisitor = InDepthNodeVisitor<RemoveTableAliasMatcher, true>;

/// QueryTree is used for caching subqueries, therefore ast has unnecessary aliases (__table1, __table2, ...)
/// Remove these aliases from ast before using it for caching.
ASTPtr removeTableAliases(ASTPtr ast)
{
    RemoveTableAliasVisitor::Data visitor_data;
    RemoveTableAliasVisitor(visitor_data).visit(ast);

    return ast;
}

/// Does the element produce one result column whose name, type and values do not depend on its position? `*`, `COLUMNS(...)` and
/// `untuple(...)` produce any number of columns; an expression without an alias can get a positional name, e.g. `_subquery_1`.
bool isMovableSelectListElement(const ASTPtr & element)
{
    if (element->as<ASTIdentifier>())
        return true;
    const auto * function = element->as<ASTFunction>();
    return (element->as<ASTLiteral>() || (function && function->name != "untuple")) && !element->tryGetAlias().empty();
}

/// `untuple` can resolve to any number of columns, and a SQL user-defined function or an aliased lambda to any expression, also when
/// reached through an alias. The rows of several `arrayJoin`s (`unnest`) are their Cartesian product in the order of the SELECT list.
bool dependsOnSelectListOrder(const IAST & ast)
{
    if (const auto * function = ast.as<ASTFunction>())
    {
        if (function->name == "untuple"
            || ((function->isLambdaFunction() || function->name == "lambda") && !function->tryGetAlias().empty())
            || UserDefinedSQLFunctionFactory::instance().tryGet(function->name)
            || FunctionFactory::instance().getAliasToOrName(function->name) == "arrayJoin")
            return true;
    }
    return std::ranges::any_of(ast.children, [](const ASTPtr & child) { return dependsOnSelectListOrder(*child); });
}

using AliasReferences = UnorderedMapWithMemoryTracking<String, UnorderedSetWithMemoryTracking<String>>;

/// Maps every alias of an expression in `ast` to the identifiers inside it; a table or subquery alias in FROM or JOIN is not one.
void collectAliasReferences(
    const IAST & ast, bool is_table_expression, VectorWithMemoryTracking<String> & enclosing_aliases, AliasReferences & references)
{
    const String alias = is_table_expression ? String() : ast.tryGetAlias();
    if (!alias.empty())
    {
        references.try_emplace(alias);
        enclosing_aliases.push_back(alias);
    }

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        for (const auto & enclosing_alias : enclosing_aliases)
        {
            auto & names = references[enclosing_alias];
            names.insert(identifier->name());
            if (identifier->compound())
                names.insert(identifier->name_parts.front());
        }
    }

    const bool children_are_table_expressions = ast.as<ASTTableExpression>() != nullptr;
    for (const auto & child : ast.children)
        collectAliasReferences(*child, children_are_table_expressions, enclosing_aliases, references);

    if (!alias.empty())
        enclosing_aliases.pop_back();
}

/// While the analyzer resolves an alias, an identifier of that name is a column, so in a cycle like `SELECT a + 1 AS b, b + 1 AS a` the
/// values depend on which alias the SELECT list reaches first. An alias that refers only to itself is resolved the same everywhere.
bool hasAliasCycle(const IAST & ast)
{
    AliasReferences references;
    VectorWithMemoryTracking<String> enclosing_aliases;
    collectAliasReferences(ast, /*is_table_expression=*/ false, enclosing_aliases, references);

    /// Kahn's algorithm: the aliases that cannot be removed form a cycle.
    UnorderedMapWithMemoryTracking<String, size_t> num_referring;
    for (const auto & [alias, names] : references)
    {
        num_referring.try_emplace(alias, 0);
        for (const auto & name : names)
            if (name != alias && references.contains(name))
                ++num_referring[name];
    }

    VectorWithMemoryTracking<String> removable;
    for (const auto & [alias, num] : num_referring)
        if (num == 0)
            removable.push_back(alias);

    size_t num_removed = 0;
    while (!removable.empty())
    {
        const String alias = std::move(removable.back());
        removable.pop_back();
        ++num_removed;
        for (const auto & name : references.at(alias))
            if (name != alias && references.contains(name) && --num_referring[name] == 0)
                removable.push_back(name);
    }
    return num_removed != references.size();
}

/// A positional argument of GROUP BY, ORDER BY or LIMIT BY, detected as in `QueryAnalyzer::replaceNodesWithPositionalArguments`.
ASTLiteral * tryGetPositionalArgument(const ASTPtr & element)
{
    const ASTPtr & expression = element->as<ASTOrderByElement>() ? element->children.at(0) : element;
    auto * literal = expression->as<ASTLiteral>();
    if (literal && (literal->value.getType() == Field::Types::UInt64 || literal->value.getType() == Field::Types::Int64))
        return literal;
    return nullptr;
}

/// The 0-based position a positional argument refers to in a SELECT list with `size` elements: 1-based, negative ones count from the end.
std::optional<size_t> getPosition(const ASTLiteral & literal, size_t size)
{
    if (literal.value.getType() == Field::Types::UInt64)
    {
        const UInt64 position = literal.value.safeGet<UInt64>();
        if (position >= 1 && position <= size)
            return position - 1;
        return std::nullopt;
    }
    const Int64 position = literal.value.safeGet<Int64>();
    if (position >= 1 && static_cast<UInt64>(position) <= size)
        return position - 1;
    if (position < 0 && position >= -static_cast<Int64>(size))
        return static_cast<size_t>(static_cast<Int64>(size) + position);
    return std::nullopt;
}

/// Sorts the SELECT list of a top-level `SELECT` by element hashes and renumbers positional arguments to match. Returns the position
/// in the query of each element of the sorted list (empty if it is the order of the query), or `std::nullopt` if the order is kept.
std::optional<VectorWithMemoryTracking<size_t>> sortSelectList(ASTPtr & ast, const Settings & settings)
{
    auto * select = ast->as<ASTSelectQuery>();
    if (const auto * select_with_union = ast->as<ASTSelectWithUnionQuery>();
        select_with_union && select_with_union->list_of_selects && select_with_union->list_of_selects->children.size() == 1)
        select = select_with_union->list_of_selects->children.front()->as<ASTSelectQuery>();

    /// `ORDER BY ALL` and the keys of `GROUP BY ALL WITH ROLLUP` follow the SELECT list.
    if (!select || !select->select() || select->order_by_all || (select->group_by_all && select->group_by_with_rollup))
        return {};

    ASTs & elements = select->refSelect()->children;
    const size_t size = elements.size();
    if (size < 2 || !std::ranges::all_of(elements, isMovableSelectListElement) || dependsOnSelectListOrder(*ast) || hasAliasCycle(*ast))
        return {};

    VectorWithMemoryTracking<std::pair<ASTLiteral *, size_t>> positional_arguments;
    if (settings[Setting::enable_positional_arguments])
    {
        auto collect = [&](const ASTPtr & list)
        {
            if (!list)
                return true;
            for (const auto & element : list->children)
            {
                if (auto * literal = tryGetPositionalArgument(element))
                {
                    /// The alias of a positional argument has the value of the literal, which renumbering would change.
                    auto position = getPosition(*literal, size);
                    if (!position || !literal->tryGetAlias().empty())
                        return false;
                    positional_arguments.emplace_back(literal, *position);
                }
            }
            return true;
        };

        bool valid = collect(select->orderBy()) && collect(select->limitBy());
        if (select->group_by_with_grouping_sets && select->groupBy())
        {
            for (const auto & grouping_set : select->groupBy()->children)
                valid = valid && grouping_set->as<ASTExpressionList>() && collect(grouping_set);
        }
        else
        {
            valid = valid && collect(select->groupBy());
        }
        if (!valid)
            return {};
    }

    VectorWithMemoryTracking<IASTHash> hashes;
    hashes.reserve(size);
    for (const auto & element : elements)
        hashes.push_back(element->getTreeHash(/*ignore_aliases=*/ false));

    /// Columns of the same name are told apart by position.
    UnorderedMapWithMemoryTracking<String, IASTHash> hash_by_name;
    for (size_t i = 0; i < size; ++i)
        if (auto [it, inserted] = hash_by_name.emplace(elements[i]->getAliasOrColumnName(), hashes[i]); !inserted && it->second != hashes[i])
            return {};

    VectorWithMemoryTracking<size_t> order(size);
    iota(order.data(), order.size(), size_t(0));
    std::ranges::stable_sort(order, [&](size_t lhs, size_t rhs) { return hashes[lhs] < hashes[rhs]; });

    VectorWithMemoryTracking<size_t> sorted_position(size);
    for (size_t i = 0; i < size; ++i)
        sorted_position[order[i]] = i;
    for (auto & [literal, position] : positional_arguments)
        literal->value = Field(static_cast<UInt64>(sorted_position[position] + 1));

    if (std::ranges::is_sorted(order))
        return VectorWithMemoryTracking<size_t>{};

    ASTs sorted_elements;
    sorted_elements.reserve(size);
    for (size_t position : order)
        sorted_elements.push_back(elements[position]);
    elements = std::move(sorted_elements);
    return order;
}

/// Moves values per result column from the order of the query into the order of the entry or back, see `Key::result_column_order`.
template <typename Values>
Values reorder(Values values, const VectorWithMemoryTracking<size_t> & order, bool to_entry)
{
    Values res(values.size());
    for (size_t i = 0; i < order.size(); ++i)
    {
        if (to_entry)
            res[i] = std::move(values[order[i]]);
        else
            res[order[i]] = std::move(values[i]);
    }
    return res;
}

void reorderColumns(Chunk & chunk, const VectorWithMemoryTracking<size_t> & order, bool to_entry)
{
    const size_t num_rows = chunk.getNumRows();
    chunk.setColumns(reorder(chunk.detachColumns(), order, to_entry), num_rows);
}

SharedHeader reorderColumns(const Block & header, const VectorWithMemoryTracking<size_t> & order, bool to_entry)
{
    return std::make_shared<const Block>(reorder(header.getColumnsWithTypeAndName(), order, to_entry));
}

/// The key under which the writer stores the entry: header and result column origins in the order of the entry.
QueryResultCache::Key toEntryOrder(const QueryResultCache::Key & key)
{
    QueryResultCache::Key res = key;
    if (!key.result_column_order.empty() && key.result_column_order.size() == key.header->columns())
    {
        res.header = reorderColumns(*key.header, key.result_column_order, /*to_entry=*/ true);
        if (!res.result_column_origins.empty())
            res.result_column_origins = reorder(std::move(res.result_column_origins), key.result_column_order, /*to_entry=*/ true);
        res.result_column_order.clear();
    }
    return res;
}

/// A subquery can override `max_rows_to_read` and `read_overflow_mode` in its own settings,
/// but `ReadProgressCallback` still checks limits from the enclosing queries. With `break`
/// the source can finish successfully after a prefix, which is only reusable under the same limits.
void hashStorageLimits(SipHash & hash, const StorageLimitsList & storage_limits)
{
    UInt64 count = 0;
    for (const auto & limits : storage_limits)
    {
        const auto & local = limits.local_limits;
        const auto & speed = local.speed_limits;
        /// An extra nesting level without limits should not prevent a cache hit.
        if (!local.size_limits.hasLimits() && !limits.leaf_limits.hasLimits()
            && !speed.min_execution_rps && !speed.max_execution_rps && !speed.min_execution_bps && !speed.max_execution_bps
            && speed.max_execution_time == 0 && speed.max_estimated_execution_time == 0)
            continue;

        ++count;
        hash.update(local.mode);
        hash.update(local.size_limits.max_rows);
        hash.update(local.size_limits.max_bytes);
        hash.update(local.size_limits.overflow_mode);
        hash.update(limits.leaf_limits.max_rows);
        hash.update(limits.leaf_limits.max_bytes);
        hash.update(limits.leaf_limits.overflow_mode);
        hash.update(speed.min_execution_rps);
        hash.update(speed.max_execution_rps);
        hash.update(speed.min_execution_bps);
        hash.update(speed.max_execution_bps);
        hash.update(speed.max_execution_time.totalMicroseconds());
        hash.update(speed.max_estimated_execution_time.totalMicroseconds());
        hash.update(speed.timeout_before_checking_execution_speed.totalMicroseconds());
        hash.update(local.timeout_overflow_mode);
    }
    /// Include zero too, so an unrestricted lookup cannot reuse an old on-disk entry that omitted limits.
    hash.update(count);
}

/// Returns the hash, the query string and, for a top-level query whose SELECT list was sorted for the hash (see `sortSelectList`),
/// the position in the query of each result column in the order of the entry.
std::tuple<IASTHash, String, VectorWithMemoryTracking<size_t>> calculateASTHashAndQueryString(
    ASTPtr ast, const String & current_database, const Settings & settings, const StorageLimitsList * subquery_limits)
{
    ast = ast->clone();
    if (subquery_limits)
        ast = removeTableAliases(ast);
    /// Keep the cache-related `SETTINGS` in the query displayed by `system.query_cache`.
    auto query_string = ast->formatForLogging();
    std::optional<VectorWithMemoryTracking<size_t>> result_column_order;
    if (!subquery_limits)
        result_column_order = sortSelectList(ast, settings);
    const bool is_select_list_sorted = result_column_order.has_value();
    ast = removeQueryResultCacheSettings(ast);

    /// Hash the AST, we must consider aliases (issue #56258)
    SipHash hash;
    ast->updateTreeHash(hash, /*ignore_aliases=*/ false);

    /// Whether the order of the SELECT list is kept can depend on the existing SQL user-defined functions, so a sorted list must not get
    /// the key of an equal list whose order was kept.
    if (is_select_list_sorted)
        hash.update("sorted SELECT list");

    /// Also hash the database specified via SQL `USE db`, otherwise identifiers in same query (AST) may mean different columns in different
    /// tables (issue #64136)
    hash.update(current_database);

    /// Finally, hash the (changed) settings as they might affect the query result (e.g. think of settings `additional_table_filters` and `limit`).
    /// Note: allChanged() returns the settings in random order. Also, update()-s of the composite hash must be done in deterministic order.
    /// Therefore, collect and sort the settings first, then hash them.
    auto changed_settings = settings.changes();
    std::vector<std::pair<String, String>> changed_settings_sorted; /// (name, value)
    for (const auto & change : changed_settings)
    {
        const String & name = change.name;
        if (!isSettingIgnoredInQueryResultCache(name)) /// see removeQueryResultCacheSettings() and isSubquerySpecificSetting() for why this is a good idea
            changed_settings_sorted.push_back({name, Settings::valueToStringUtil(change.name, change.value)});
    }

    /// The Planner forcibly sets `extremes`, `max_result_bytes`, `max_result_rows` for subqueries, which makes them
    /// appear in `settings.changes()`. Non-subquery executions of the same AST typically don't have these in their
    /// changed settings. To ensure cache hits between subquery writes and subquery reads, normalize by always
    /// including the default values of these settings for subqueries.
    if (subquery_limits)
    {
        if (!changed_settings.tryGet("extremes"))
            changed_settings_sorted.push_back({"extremes", settings[Setting::extremes].toString()});

        if (!changed_settings.tryGet("max_result_bytes"))
            changed_settings_sorted.push_back({"max_result_bytes", settings[Setting::max_result_bytes].toString()});

        if (!changed_settings.tryGet("max_result_rows"))
            changed_settings_sorted.push_back({"max_result_rows", settings[Setting::max_result_rows].toString()});
    }

    std::sort(changed_settings_sorted.begin(), changed_settings_sorted.end(), [](auto & lhs, auto & rhs) { return lhs.first < rhs.first; });
    for (const auto & setting : changed_settings_sorted)
    {
        hash.update(setting.first);
        hash.update(setting.second);
    }

    if (subquery_limits)
        hashStorageLimits(hash, *subquery_limits);

    return {getSipHash128AsPair(hash), std::move(query_string), std::move(result_column_order).value_or(VectorWithMemoryTracking<size_t>{})};
}

}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    SharedHeader header_,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    bool is_shared_,
    std::chrono::time_point<std::chrono::system_clock> created_at_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool is_compressed_,
    const StorageLimitsList * subquery_limits)
    : header(std::move(header_))
    , user_id(user_id_)
    , current_user_roles(current_user_roles_)
    , is_shared(is_shared_)
    , created_at(created_at_)
    , expires_at(expires_at_)
    , is_compressed(is_compressed_)
    , query_id(query_id_)
    , tag(settings[Setting::query_cache_tag])
    , is_subquery(subquery_limits != nullptr)
{
    auto [hash, qs, order] = calculateASTHashAndQueryString(ast_, current_database, settings, subquery_limits);
    ast_hash = hash;
    query_string = std::move(qs);
    result_column_order = std::move(order);
}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    const StorageLimitsList * subquery_limits)
    : QueryResultCache::Key(
            ast_,
            current_database,
            settings,
            std::make_shared<const Block>(Block{}),
            query_id_,
            user_id_,
            current_user_roles_,
            false,
            std::chrono::system_clock::from_time_t(1),
            std::chrono::system_clock::from_time_t(1),
            false,
            subquery_limits)
    /// ^^ dummy values for everything except AST, current database, query_id, user name/roles
{
}

bool QueryResultCache::Key::operator==(const Key & other) const
{
    return ast_hash == other.ast_hash && is_subquery == other.is_subquery;
}

size_t QueryResultCache::KeyHasher::operator()(const Key & key) const
{
    SipHash hash;
    hash.update(key.ast_hash.low64);
    hash.update(key.is_subquery);
    return hash.get64();
}

size_t QueryResultCache::EntryWeight::operator()(const Entry & entry) const
{
    size_t res = 0;
    for (const auto & chunk : entry.chunks)
        res += chunk.allocatedBytes();
    res += entry.totals.has_value() ? entry.totals->allocatedBytes() : 0;
    res += entry.extremes.has_value() ? entry.extremes->allocatedBytes() : 0;
    return res;
}

bool QueryResultCache::IsStale::operator()(const Key & key) const
{
    return (key.expires_at < std::chrono::system_clock::now());
};

bool QueryResultCache::IsAccessible::operator()(const Key & key, const Key & entry_key) const
{
    if (entry_key.is_shared)
        return true;

    return entry_key.user_id == key.user_id && entry_key.current_user_roles == key.current_user_roles;
}

QueryResultCacheWriter::QueryResultCacheWriter(
    Cache & cache_,
    const QueryResultCache::Key & key_,
    size_t max_entry_size_in_bytes_,
    size_t max_entry_size_in_rows_,
    std::chrono::milliseconds min_query_runtime_,
    bool squash_partial_results_,
    size_t max_block_size_,
    bool write_to_memory_cache_,
    QueryResultCacheOnDiskPtr on_disk_cache_)
    : cache(cache_)
    , key(toEntryOrder(key_))
    , result_column_order(key_.result_column_order)
    , max_entry_size_in_bytes(max_entry_size_in_bytes_)
    , max_entry_size_in_rows(max_entry_size_in_rows_)
    , min_query_runtime(min_query_runtime_)
    , squash_partial_results(squash_partial_results_)
    , max_block_size(max_block_size_)
    , write_to_memory_cache(write_to_memory_cache_)
    , on_disk_cache(on_disk_cache_)
{
    if (!result_column_order.empty() && result_column_order.size() != key_.header->columns())
    {
        LOG_TRACE(logger, "Skipped insert because the result columns do not match the SELECT list, query: {}", doubleQuoteString(key.query_string));
        skip_memory_insert = true;
        skip_disk_insert = true;
        skip_insert = true;
        return;
    }

    if (!write_to_memory_cache)
        skip_memory_insert = true;
    else if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
    {
        skip_memory_insert = true; /// Key already contained in cache and did not expire yet --> don't replace it
        LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
    }

    if (!on_disk_cache)
        skip_disk_insert = true;

    if (skip_memory_insert && skip_disk_insert)
        skip_insert = true; /// don't even buffer the query result
}

QueryResultCacheWriter::QueryResultCacheWriter(const QueryResultCacheWriter & other)
    : cache(other.cache)
    , key(other.key)
    , result_column_order(other.result_column_order)
    , max_entry_size_in_bytes(other.max_entry_size_in_bytes)
    , max_entry_size_in_rows(other.max_entry_size_in_rows)
    /// The copy keeps the original's notion of when the query started, so `min_query_runtime` is still
    /// measured from the construction of the first writer. A copy is made when the plan holding the writer
    /// is cloned - e.g. by `FutureSetFromSubquery::buildOrderedSetInplace`, where the copy is the only
    /// writer that is ever finalized - and restarting the timer there would make cache eligibility depend
    /// on the plan shape: a subquery would silently stop populating the cache just because its plan became
    /// clonable.
    , query_start_time(other.query_start_time)
    , min_query_runtime(other.min_query_runtime)
    , squash_partial_results(other.squash_partial_results)
    , max_block_size(other.max_block_size)
    , write_to_memory_cache(other.write_to_memory_cache)
    , on_disk_cache(other.on_disk_cache)
    , skip_memory_insert(other.skip_memory_insert)
    , skip_disk_insert(other.skip_disk_insert)
    /// The copy also inherits the original's early-skip decision. `skip_insert` is set in the
    /// constructor when the cache already holds a non-stale entry for the key, which happens whenever
    /// the read probe is not performed (`enable_reads_from_query_cache = 0`) or another query filled the
    /// key in the meantime. Resetting it to `false` in the copy would make the cloned plan - the only one
    /// that is ever finalized on the successful in-place build path - buffer the whole result just to
    /// discard it in `finalizeWrite`.
    , skip_insert(other.skip_insert.load())
    , insert_token(other.insert_token)
{
}

void QueryResultCacheWriter::buffer(Chunk && chunk, ChunkType chunk_type)
{
    if (skip_insert)
        return;

    fiu_do_on(FailPoints::query_result_cache_before_buffer,
    {
        FailPointInjection::notifyPauseAndWaitForResume(FailPoints::query_result_cache_before_buffer);
    });

    /// Reading from the query result cache is implemented using processor `SourceFromChunks` which inherits from `ISource`. The latter has
    /// logic which finishes processing (= calls `.finish()` on the output port + returns `Status::Finished`) when the derived class returns
    /// an empty chunk. If this empty chunk is not the last chunk, i.e. if it is followed by non-empty chunks, the query result will be
    /// incorrect. This situation should theoretically never occur in practice but who knows... To be on the safe side, writing into the
    /// query result cache now rejects empty chunks and thereby avoids this scenario.
    if (chunk.empty())
        return;

    if (!result_column_order.empty())
        reorderColumns(chunk, result_column_order, /*to_entry=*/ true);

    ProfileEvents::increment(ProfileEvents::QueryCacheWrittenRows, chunk.getNumRows());
    ProfileEvents::increment(ProfileEvents::QueryCacheWrittenBytes, chunk.bytes());

    std::lock_guard lock(mutex);

    switch (chunk_type)
    {
        case ChunkType::Result:
        {
            /// Normal query result chunks are simply buffered. They are squashed and compressed later in finalizeWrite().
            query_result->chunks.emplace_back(std::move(chunk));
            break;
        }
        case ChunkType::Totals:
        case ChunkType::Extremes:
        {
            /// For simplicity, totals and extremes chunks are immediately squashed (totals/extremes are obscure and even if enabled, few
            /// such chunks are expected).
            auto & buffered_chunk = (chunk_type == ChunkType::Totals) ? query_result->totals : query_result->extremes;

            removeSpecialColumnRepresentations(chunk);
            convertToFullIfConst(chunk);

            if (!buffered_chunk.has_value())
                buffered_chunk = std::move(chunk);
            else
                buffered_chunk->append(chunk);

            break;
        }
    }
}

void QueryResultCacheWriter::markResultIncomplete()
{
    result_is_incomplete = true;
}

void QueryResultCacheWriter::finalizeWrite()
{
    /// The main, totals and extremes streams share a writer. All chunks are buffered before
    /// the first call to `finalizeWrite`, which attempts the insert once for all streams.
    if (was_finalized.exchange(true))
        return;

    /// Release only after the existing pipeline finalization path has attempted the write.
    /// If the pipeline fails or is discarded, destruction of the last token reports failure.
    if (!skip_insert)
        finalizeWriteImpl();
    if (insert_token)
        insert_token->finish(true);
}

void QueryResultCacheWriter::finalizeWriteImpl()
{
    std::lock_guard lock(mutex);

    /// Check some reasons why the entry must not be cached:

    if (result_is_incomplete)
    {
        LOG_TRACE(logger, "Skipped insert because the query result is incomplete (a consumer stopped reading it before the end), query: {}", doubleQuoteString(key.query_string));
        return;
    }

    if (auto query_runtime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - query_start_time); query_runtime < min_query_runtime)
    {
        LOG_TRACE(logger, "Skipped insert because the query is not expensive enough, query runtime: {} msec (minimum query runtime: {} msec), query: {}",
                query_runtime.count(), min_query_runtime.count(), doubleQuoteString(key.query_string));
        return;
    }

    if (!skip_memory_insert)
    {
        if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
        {
            /// Same check as in ctor because a parallel Writer could have inserted the current key in the meantime.
            /// The corresponding re-check for the on-disk cache happens inside QueryResultCacheOnDisk::write.
            LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
            skip_memory_insert = true;
        }
    }

    if (skip_memory_insert && skip_disk_insert)
        return;

    if (squash_partial_results)
    {
        /// Squash partial result chunks to chunks of size 'max_block_size' each. This costs some performance but provides a more natural
        /// compression of neither too small nor big blocks. Also, it will look like 'max_block_size' is respected when the query result is
        /// served later on from the query result cache.

        Chunks squashed_chunks;
        size_t rows_remaining_in_squashed = 0; /// how many further rows can the last squashed chunk consume until it reaches max_block_size

        for (auto & chunk : query_result->chunks)
        {
            removeSpecialColumnRepresentations(chunk);
            convertToFullIfConst(chunk);

            const size_t rows_chunk = chunk.getNumRows();
            if (rows_chunk == 0)
                continue;

            size_t rows_chunk_processed = 0;
            while (true)
            {
                if (rows_remaining_in_squashed == 0)
                {
                    Chunk empty_chunk = Chunk(chunk.cloneEmptyColumns(), 0);
                    squashed_chunks.push_back(std::move(empty_chunk));
                    rows_remaining_in_squashed = max_block_size;
                }

                const size_t rows_to_append = std::min(rows_chunk - rows_chunk_processed, rows_remaining_in_squashed);
                squashed_chunks.back().append(chunk, rows_chunk_processed, rows_to_append);
                rows_chunk_processed += rows_to_append;
                rows_remaining_in_squashed -= rows_to_append;

                if (rows_chunk_processed == rows_chunk)
                    break;
            }
        }

        query_result->chunks = std::move(squashed_chunks);
    }

    auto count_rows_in_chunks = [](const QueryResultCache::Entry & entry)
    {
        size_t res = 0;
        for (const auto & chunk : entry.chunks)
            res += chunk.getNumRows();
        res += entry.totals.has_value() ? entry.totals->getNumRows() : 0;
        res += entry.extremes.has_value() ? entry.extremes->getNumRows() : 0;
        return res;
    };

    if (!skip_disk_insert)
    {
        /// The maximum entry size applies to both backends. Each backend measures the entry the way it is going to store it: the
        /// in-memory backend checks the weight of the (possibly compressed) columns further below, the on-disk backend checks the
        /// size of the serialized entry inside `write`, because the in-memory weight says little about the bytes on disk (the
        /// per-column allocations differ from the `Native` framing plus the compression, in both directions). Only the row limit is
        /// the same for both backends, so it is checked here upfront.
        /// A limit of 0 means that nothing may be cached, same as for the in-memory backend. The writer is normally not created then
        /// (see `canWriteToQueryResultCacheOnDisk`), but the limits may have been reconfigured since.
        const size_t entry_size_in_rows = count_rows_in_chunks(*query_result);
        if (max_entry_size_in_bytes == 0 || max_entry_size_in_rows == 0)
        {
            LOG_TRACE(logger, "Skipped insert into the on-disk query result cache because the maximum entry size is 0, query: {}",
                    doubleQuoteString(key.query_string));
        }
        else if (entry_size_in_rows > max_entry_size_in_rows)
        {
            LOG_TRACE(logger, "Skipped insert into the on-disk query result cache because the query result is too big, query result size in rows: {} (maximum size: {}), query: {}",
                    entry_size_in_rows, max_entry_size_in_rows, doubleQuoteString(key.query_string));
        }
        else
        {
            on_disk_cache->write(key, *query_result, max_entry_size_in_bytes); /// best-effort, logs instead of throwing
        }
    }

    if (skip_memory_insert)
        return;

    if (key.is_compressed)
    {
        /// Compress result chunks. Reduces the space consumption of the cache but means reading from it will be slower due to decompression.

        Chunks compressed_chunks;

        for (const auto & chunk : query_result->chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns compressed_columns;
            for (const auto & column : columns)
            {
                auto compressed_column = column->compress(/*force_compression=*/false);
                compressed_columns.push_back(compressed_column);
            }
            Chunk compressed_chunk(compressed_columns, chunk.getNumRows());
            compressed_chunks.push_back(std::move(compressed_chunk));
        }
        query_result->chunks = std::move(compressed_chunks);
    }

    /// Check more reasons why the entry must not be cached.

    size_t new_entry_size_in_bytes = QueryResultCache::EntryWeight()(*query_result);
    size_t new_entry_size_in_rows = count_rows_in_chunks(*query_result);

    if ((new_entry_size_in_bytes > max_entry_size_in_bytes) || (new_entry_size_in_rows > max_entry_size_in_rows))
    {
        LOG_TRACE(logger, "Skipped insert because the query result is too big, query result size: {} (maximum size: {}), query result size in rows: {} (maximum size: {}), query: {}",
                formatReadableSizeWithBinarySuffix(new_entry_size_in_bytes, 0), formatReadableSizeWithBinarySuffix(max_entry_size_in_bytes, 0), new_entry_size_in_rows, max_entry_size_in_rows, doubleQuoteString(key.query_string));
        return;
    }

    cache.set(key, query_result);

    LOG_TRACE(logger, "Stored query result of query {}", doubleQuoteString(key.query_string));
}

/// Creates a source processor which serves result chunks stored in the query result cache, and separate sources for optional totals/extremes.
void QueryResultCacheReader::buildSourceFromChunks(
    SharedHeader header,
    Chunks && chunks,
    const std::optional<Chunk> & totals,
    const std::optional<Chunk> & extremes,
    ResultColumnOrigins origins,
    const VectorWithMemoryTracking<size_t> & order)
{
    if (!order.empty())
    {
        if (order.size() != header->columns())
        {
            LOG_TRACE(logger, "The result columns of the cached query result do not match the SELECT list");
            return; /// no source -> `hasCacheEntryForKey` is false, a miss
        }
        header = reorderColumns(*header, order, /*to_entry=*/ false);
        for (auto & chunk : chunks)
            reorderColumns(chunk, order, /*to_entry=*/ false);
        if (!origins.empty())
            origins = reorder(std::move(origins), order, /*to_entry=*/ false);
    }
    result_column_origins = std::move(origins);

    /// Some bookkeeping for profile events
    size_t total_rows = 0;
    size_t total_bytes = 0;
    for (const auto & chunk : chunks)
    {
        total_rows += chunk.getNumRows();
        total_bytes += chunk.bytes();
    }
    /// Recorded by `hasCacheEntryForKey`, not here: a query whose quota over profile events is exhausted probes the cache, but is
    /// rejected before it reads the result, so it must not be charged with these events.
    read_rows = total_rows;
    read_bytes = total_bytes;

    source_from_chunks = std::make_unique<SourceFromChunks>(header, std::move(chunks));

    if (totals.has_value())
    {
        Chunks chunks_totals;
        chunks_totals.emplace_back(totals->clone());
        if (!order.empty())
            reorderColumns(chunks_totals.back(), order, /*to_entry=*/ false);
        source_from_chunks_totals = std::make_unique<SourceFromChunks>(header, std::move(chunks_totals));
    }

    if (extremes.has_value())
    {
        Chunks chunks_extremes;
        chunks_extremes.emplace_back(extremes->clone());
        if (!order.empty())
            reorderColumns(chunks_extremes.back(), order, /*to_entry=*/ false);
        source_from_chunks_extremes = std::make_unique<SourceFromChunks>(header, std::move(chunks_extremes));
    }
}

QueryResultCacheReader::QueryResultCacheReader(Source source_)
    : source(source_)
{
}

QueryResultCacheReader::QueryResultCacheReader(
    Source source_,
    SharedHeader header,
    QueryResultCache::Entry && entry,
    ResultColumnOrigins && result_column_origins_,
    std::chrono::time_point<std::chrono::system_clock> created_at_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool ignore_quota_,
    size_t on_disk_read_bytes_,
    const VectorWithMemoryTracking<size_t> & result_column_order_)
    : source(source_)
    , on_disk_read_bytes(on_disk_read_bytes_)
{
    buildSourceFromChunks(header, std::move(entry.chunks), entry.totals, entry.extremes, std::move(result_column_origins_), result_column_order_);

    created_at = created_at_;
    expires_at = expires_at_;
    ignore_quota = ignore_quota_;
}

QueryResultCacheReader::QueryResultCacheReader(Cache & cache_, const Cache::Key & key, const std::lock_guard<std::mutex> &)
{
    auto entry = cache_.getWithKey(key);

    if (!entry.has_value())
    {
        LOG_TRACE(logger, "No query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    const auto & entry_key = entry->key;
    const auto & entry_mapped = entry->mapped;

    if (!QueryResultCache::IsAccessible()(key, entry_key))
    {
        LOG_TRACE(logger, "Inaccessible query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (QueryResultCache::IsStale()(entry_key))
    {
        LOG_TRACE(logger, "Stale query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (!entry_key.is_compressed)
    {
        // Cloning chunks isn't exactly great. It could be avoided by another indirection, i.e. wrapping Entry's members chunks, totals and
        // extremes into shared_ptrs and assuming that the lifecycle of these shared_ptrs coincides with the lifecycle of the Entry
        // shared_ptr. This is not done 1. to keep things simple 2. this case (uncompressed chunks) is the exceptional case, in the other
        // case (the default case aka. compressed chunks) we need to decompress the entry anyways and couldn't apply the potential
        // optimization.

        Chunks cloned_chunks;
        for (const auto & chunk : entry_mapped->chunks)
            cloned_chunks.push_back(chunk.clone());

        buildSourceFromChunks(
            entry_key.header, std::move(cloned_chunks), entry_mapped->totals, entry_mapped->extremes, entry_key.result_column_origins,
            key.result_column_order);
    }
    else
    {
        Chunks decompressed_chunks;
        const Chunks & chunks = entry_mapped->chunks;
        for (const auto & chunk : chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns decompressed_columns;
            for (const auto & column : columns)
            {
                auto decompressed_column = column->decompress();
                decompressed_columns.push_back(decompressed_column);
            }
            Chunk decompressed_chunk(decompressed_columns, chunk.getNumRows());
            decompressed_chunks.push_back(std::move(decompressed_chunk));
        }

        buildSourceFromChunks(
            entry_key.header, std::move(decompressed_chunks), entry_mapped->totals, entry_mapped->extremes, entry_key.result_column_origins,
            key.result_column_order);
    }

    created_at = entry_key.created_at;
    expires_at = entry_key.expires_at;
    ignore_quota = entry_key.ignore_quota;

    LOG_TRACE(logger, "Query result found for query {}", doubleQuoteString(key.query_string));
}

bool QueryResultCacheReader::hasCacheEntryForKey(bool update_profile_events) const
{
    bool has_entry = (source_from_chunks != nullptr);

    if (update_profile_events)
    {
        /// Only the per-backend breakdown of the on-disk cache is recorded here. `QueryCacheHits` / `QueryCacheMisses` describe
        /// the query result cache as a whole and are recorded by `recordProbeResult` once every backend has been probed: with
        /// both backends enabled, a miss in memory followed by a hit on disk is a hit of the query result cache.
        if (source == Source::OnDisk)
            ProfileEvents::increment(has_entry ? ProfileEvents::QueryCacheOnDiskHits : ProfileEvents::QueryCacheOnDiskMisses);

        if (has_entry)
        {
            ProfileEvents::increment(ProfileEvents::QueryCacheReadRows, read_rows);
            ProfileEvents::increment(ProfileEvents::QueryCacheReadBytes, read_bytes);
            if (on_disk_read_bytes)
                ProfileEvents::increment(ProfileEvents::QueryCacheOnDiskReadBytes, on_disk_read_bytes);
        }

        /// The age of the entry is a property of the hit and not of the backend that served it, so it is recorded for both.
        if (has_entry)
        {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now() - created_at).count();
            ProfileEvents::increment(ProfileEvents::QueryCacheAgeSeconds, age);
        }
    }

    return has_entry;
}

void QueryResultCacheReader::recordProbeResult(bool has_entry)
{
    ProfileEvents::increment(has_entry ? ProfileEvents::QueryCacheHits : ProfileEvents::QueryCacheMisses);
}

void QueryResultCacheReader::recordMiss(bool probed_on_disk)
{
    if (probed_on_disk)
        ProfileEvents::increment(ProfileEvents::QueryCacheOnDiskMisses);
    recordProbeResult(false);
}


std::chrono::time_point<std::chrono::system_clock> QueryResultCacheReader::entryCreatedAt()
{
    chassert(hasCacheEntryForKey(false));
    return created_at;
}

std::chrono::time_point<std::chrono::system_clock> QueryResultCacheReader::entryExpiresAt()
{
    chassert(hasCacheEntryForKey(false));
    return expires_at;
}

bool QueryResultCacheReader::entryIgnoresQuota() const
{
    chassert(hasCacheEntryForKey(false));
    return ignore_quota;
}

const ResultColumnOrigins & QueryResultCacheReader::entryResultColumnOrigins() const
{
    chassert(hasCacheEntryForKey(false));
    return result_column_origins;
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSource()
{
    return std::move(source_from_chunks);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceTotals()
{
    return std::move(source_from_chunks_totals);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceExtremes()
{
    return std::move(source_from_chunks_extremes);
}

QueryResultCache::QueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
    : cache(std::make_unique<TTLCachePolicy<Key, Entry, KeyHasher, EntryWeight, IsStale, IsAccessible>>(
            CurrentMetrics::QueryCacheBytes, CurrentMetrics::QueryCacheEntries, std::make_unique<PerUserTTLCachePolicyUserQuota>()))
{
    updateConfiguration(max_size_in_bytes, max_entries, max_entry_size_in_bytes_, max_entry_size_in_rows_);
}

void QueryResultCache::updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
{
    std::lock_guard lock(mutex);
    cache.setMaxSizeInBytes(max_size_in_bytes);
    cache.setMaxCount(max_entries);
    max_entry_size_in_bytes = max_entry_size_in_bytes_;
    max_entry_size_in_rows = max_entry_size_in_rows_;

    /// A cache with a zero limit can not store entries, so no writer will ever insert into it again (see `canStoreEntries`).
    /// The eviction is lazy and happens only upon insert, hence drop the existing entries now, otherwise they would linger.
    if (max_size_in_bytes == 0 || max_entries == 0 || max_entry_size_in_bytes_ == 0 || max_entry_size_in_rows_ == 0)
    {
        cache.clear();
        times_executed.clear();
    }
}

QueryResultCacheReader QueryResultCache::createReader(const Key & key)
{
    std::lock_guard lock(mutex);
    return QueryResultCacheReader(cache, key, lock);
}

QueryResultCacheWriter QueryResultCache::createWriter(
    const Key & key,
    std::chrono::milliseconds min_query_runtime,
    bool squash_partial_results,
    size_t max_block_size,
    size_t max_query_result_cache_size_in_bytes_quota,
    size_t max_query_result_cache_entries_quota,
    bool write_to_memory_cache,
    QueryResultCacheOnDiskPtr on_disk_cache)
{
    /// Update the per-user cache quotas with the values stored in the query context. This happens per query which writes into the query
    /// cache. Obviously, this is overkill but I could find the good place to hook into which is called when the settings profiles in
    /// users.xml change.
    /// user_id == std::nullopt is the internal user for which no quota can be configured
    if (key.user_id.has_value())
        cache.setQuotaForUser(*key.user_id, max_query_result_cache_size_in_bytes_quota, max_query_result_cache_entries_quota);

    size_t max_entry_size_in_bytes_copy = 0;
    size_t max_entry_size_in_rows_copy = 0;
    {
        /// Don't construct the writer under the mutex: the writer ctor may probe the on-disk cache (i.e. do disk IO).
        std::lock_guard lock(mutex);
        max_entry_size_in_bytes_copy = max_entry_size_in_bytes;
        max_entry_size_in_rows_copy = max_entry_size_in_rows;
    }
    return QueryResultCacheWriter(
        cache, key, max_entry_size_in_bytes_copy, max_entry_size_in_rows_copy, min_query_runtime, squash_partial_results, max_block_size,
        write_to_memory_cache, on_disk_cache);
}

struct QueryResultCache::InsertToken::State
{
    String subquery_owner;
    std::promise<bool> result;
    std::shared_future<bool> completed = result.get_future().share();
};

void QueryResultCache::InsertToken::finish(bool success) noexcept
{
    if (!cache)
        return;
    std::lock_guard lock(cache->mutex);
    if (!state)
        return;

    /// A clear may have detached this computation and a new query may already own the same key.
    if (auto it = cache->pending_inserts.find(id); it != cache->pending_inserts.end() && it->second == state)
        cache->pending_inserts.erase(it);
    if (!state->subquery_owner.empty())
    {
        auto it = cache->subquery_inserts_by_query.find(state->subquery_owner);
        chassert(it != cache->subquery_inserts_by_query.end() && it->second > 0);
        --it->second;
        if (it->second == 0)
            cache->subquery_inserts_by_query.erase(it);
    }
    state->result.set_value(success);
    state.reset();
}

bool QueryResultCache::waitForInsert(
    const Key & key, const ASTPtr & ast, const ContextPtr & context, const QueryResultCacheOnDiskPtr & on_disk_cache,
    std::shared_ptr<InsertToken> & owner)
{
    const auto & settings = context->getSettingsRef();
    /// Run-count and duration thresholds can prevent a write. In particular, each run must still count toward the threshold.
    const auto timeout = saturatedMicroseconds(settings[Setting::query_cache_herd_wait_timeout].totalMicroseconds());
    if (timeout.count() == 0 || settings[Setting::query_cache_min_query_runs] != 0
        || settings[Setting::query_cache_min_query_duration].totalMilliseconds() != 0)
        return false;

    const auto query_context = key.is_subquery && context->hasQueryContext() ? context->getQueryContext() : context;
    const auto process = query_context->getProcessListElement();
    const auto & query_id = query_context->getClientInfo().current_query_id;
    if (key.is_subquery)
    {
        /// Plans built for `EXPLAIN` and `DESCRIBE` do not execute the subquery. Only the initial query
        /// thread can poll the client for cancellation while planning.
        const auto group = CurrentThread::getGroup();
        if (!process || process->getQueryKind() != IAST::QueryKind::Select || query_id.empty()
            || !group || group->master_thread_id != CurrentThread::get().thread_id)
            return false;
    }

    /// Only wait for an execution that can populate a backend we read from.
    const bool memory = settings[Setting::enable_reads_from_query_cache] && canWriteToQueryResultCacheInMemory(context);
    const bool disk = on_disk_cache && on_disk_cache->readsEnabled() && canWriteToQueryResultCacheOnDisk(context, on_disk_cache);
    if (!memory && !disk)
        return false;

    /// Skip queries known to be uncacheable. Leave errors to `checkCanWriteQueryResultCache` after planning.
    if (settings[Setting::query_cache_nondeterministic_function_handling] != QueryResultCacheNondeterministicFunctionHandling::Save
        && astContainsNonDeterministicFunctions(ast, context))
        return false;
    if (settings[Setting::query_cache_system_table_handling] != QueryResultCacheSystemTableHandling::Save
        && astContainsSystemTables(ast, context))
        return false;

    /// The result hash omits the backend and access metadata. Keep unrelated misses independent.
    SipHash hash;
    hash.update(key.ast_hash.low64);
    hash.update(key.ast_hash.high64);
    hash.update(key.is_subquery);
    hash.update(memory);
    hash.update(disk);
    const bool shared = settings[Setting::query_cache_share_between_users];
    hash.update(shared);
    if (!shared)
    {
        hash.update(key.user_id.has_value());
        if (key.user_id)
            hash.update(*key.user_id);
        hash.update(key.current_user_roles.size());
        for (const auto & role : key.current_user_roles)
            hash.update(role);
    }
    if (disk)
        hash.update(settings[Setting::query_cache_on_disk_cache_name].value);
    const auto id = hash.get128();

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    const auto connected = query_context->getClientConnectedCallback();
    const auto cancel = query_context->getInteractiveCancelCallback();
    auto self = context->getQueryResultCache();
    chassert(self.get() == this && !owner);
    while (std::chrono::steady_clock::now() < deadline)
    {
        std::shared_future<bool> completed;
        {
            std::lock_guard lock(mutex);
            auto it = pending_inserts.find(id);
            if (it == pending_inserts.end())
            {
                owner = std::make_shared<InsertToken>();
                owner->id = id;
                owner->state = std::make_shared<InsertToken::State>();
                pending_inserts.emplace(id, owner->state);
                if (key.is_subquery)
                {
                    auto rollback = make_scope_fail([&] TSA_REQUIRES(mutex)
                    {
                        pending_inserts.erase(id);
                    });
                    owner->state->subquery_owner = query_id;
                    ++subquery_inserts_by_query[query_id];
                }
                /// Arm cleanup only after the last potentially throwing allocation.
                owner->cache = std::move(self);
                return true;
            }
            /// Planning cannot finish if we wait on ourselves, or if two queries plan the same
            /// subqueries in opposite orders and each waits for the other's first subquery.
            if (key.is_subquery && subquery_inserts_by_query.contains(query_id))
                return false;
            completed = it->second->completed;
        }

        ProfileEvents::increment(ProfileEvents::QueryCacheWaits);
        while (true)
        {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
                return false;
            const auto status = completed.wait_until(std::min(deadline, now + std::chrono::milliseconds(100)));

            /// Native cancellation packets and HTTP disconnects need polling even before the pipeline starts.
            if (connected && !connected())
                query_context->killCurrentQuery();
            if (process && !process->checkTimeLimit())
                return false;
            if (cancel && cancel())
                return false;
            if (status == std::future_status::ready)
                break;
        }
        /// Retry ownership only after failure. A successful but uncacheable result (e.g. too large)
        /// would otherwise serialize the waiters behind executions that cannot populate the cache.
        if (completed.get())
            return true;
    }
    return false;
}

void QueryResultCache::clear(const std::optional<String> & tag)
{
    if (tag)
    {
        auto predicate = [tag](const Key & key, const Cache::MappedPtr &) { return key.tag == tag.value(); };
        cache.remove(predicate);
    }
    else
    {
        cache.clear();
    }

    std::lock_guard lock(mutex);
    times_executed.clear();
    /// Existing waiters retain their state and the owners must still avoid circular waits.
    /// The tokens themselves remove their counts from `subquery_inserts_by_query` on completion.
    pending_inserts.clear();
}

bool QueryResultCache::canStoreEntries() const
{
    return entrySizeLimitsAllowEntries() && cache.maxSizeInBytes() != 0 && cache.maxCount() != 0;
}

bool QueryResultCache::entrySizeLimitsAllowEntries() const
{
    std::lock_guard lock(mutex);
    return max_entry_size_in_bytes != 0 && max_entry_size_in_rows != 0;
}

size_t QueryResultCache::maxSizeInBytes() const
{
    return cache.maxSizeInBytes();
}

size_t QueryResultCache::maxCount() const
{
    return cache.maxCount();
}

size_t QueryResultCache::maxEntrySizeInBytes() const
{
    std::lock_guard lock(mutex);
    return max_entry_size_in_bytes;
}

size_t QueryResultCache::sizeInBytes() const
{
    return cache.sizeInBytes();
}

size_t QueryResultCache::count() const
{
    return cache.count();
}

size_t QueryResultCache::recordQueryRun(const Key & key)
{
    std::lock_guard lock(mutex);
    size_t & key_times = times_executed[key];
    ++key_times;
    size_t times = key_times;
    // Regularly drop times_executed to avoid DOS-by-unlimited-growth.
    static constexpr auto TIMES_EXECUTED_MAX_SIZE = 10'000uz;
    if (times_executed.size() > TIMES_EXECUTED_MAX_SIZE)
        times_executed.clear();
    return times;
}

std::vector<QueryResultCache::Cache::KeyMapped> QueryResultCache::dump() const
{
    return cache.dump();
}

}

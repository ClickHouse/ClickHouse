#include <Interpreters/Cache/QueryResultCache.h>

#include <Interpreters/Cache/QueryResultCacheOnDisk.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/parseAggregateFunctionParameters.h>
#include <Analyzer/Utils.h>
#include <DataTypes/DataTypesNumber.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/QueryConsumedObjectSets.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/misc.h>
#include <Access/ContextAccess.h>
#include <Access/Common/AccessType.h>
#include <Access/EnabledRowPolicies.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageFile.h>
#include <Storages/StorageLog.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageStripeLog.h>
#include <Storages/StorageURL.h>
#include <Storages/StorageView.h>
#include <Common/typeid_cast.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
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
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/parseQuery.h>
#include <Columns/IColumn.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/TTLCachePolicy.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>
#include <future>
#include <base/defines.h> /// chassert
#include <Poco/String.h>
#include <base/scope_guard.h>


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
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool enable_writes_to_query_cache;
    extern const SettingsBool implicit_transaction;
    extern const SettingsBool enable_reads_from_query_cache;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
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
        /// Whether a bare identifier that the analyzer can resolve as a niladic function (`CURRENT_TIMESTAMP`,
        /// `now`) counts as a call of that function. The analyzer does so only when no column or alias of that
        /// name is in scope, which is not known here, so this is conservative.
        const bool check_niladic_identifiers = false;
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

        if (const auto * identifier = node->as<ASTIdentifier>(); identifier && data.check_niladic_identifiers && !identifier->compound())
        {
            if (const auto func = FunctionFactory::instance().tryGet(identifier->name(), data.context);
                func && func->allowsOmittingParentheses() && !func->isDeterministic())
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

/// Collects the tables referenced by a query so that their modification hashes can be combined into a
/// single value (see computeQueryReferencedTablesModificationHash). If the query uses a table function
/// (e.g. url(), remote()), the set of underlying objects cannot be reliably enumerated this way, so we
/// give up and signal that consistency cannot be verified.
struct CollectReferencedTablesMatcher
{
    struct Data
    {
        std::vector<StorageID> table_ids;
        /// The aliases of all table expressions; only `collectNamesMatchableByAdditionalTableFilters` needs them.
        NameSet table_expression_aliases;
        bool cannot_verify = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.cannot_verify)
            return;

        if (const auto * select = node->as<ASTSelectQuery>())
        {
            /// `WITH RECURSIVE` cannot be fully expanded by `ApplyWithSubqueryVisitor` (a recursive CTE
            /// reference stays a bare identifier inside the substituted body), so a same-named real table
            /// could be mistaken for the CTE. Fail closed.
            if (select->recursive_with)
                data.cannot_verify = true;
        }
        else if (const auto * table_expression = node->as<ASTTableExpression>())
        {
            if (table_expression->table_function)
                data.cannot_verify = true;
            for (const auto & child : {table_expression->database_and_table_name, table_expression->subquery})
                if (child && !child->tryGetAlias().empty())
                    data.table_expression_aliases.insert(child->tryGetAlias());
        }
        else if (const auto * table_identifier = node->as<ASTTableIdentifier>())
        {
            data.table_ids.push_back(table_identifier->getTableId());
        }
        else if (const auto * function = node->as<ASTFunction>())
        {
            /// A user-defined SQL function is expanded into its body only later (by
            /// `UserDefinedSQLFunctionVisitor`, after `TreeRewriter`), long after this visitor runs on the
            /// unrewritten AST. Its body can hide any of the mutable dependencies handled below - a
            /// `dictGet`, `joinGet`, `x IN table`, `eval`, or a plain table reference - so a call spelled
            /// `f(x)` looks like an ordinary function here and its hidden source would never be counted.
            /// We cannot see through it without expanding it, so fail closed on any SQL UDF.
            if (UserDefinedSQLFunctionFactory::instance().has(function->name))
            {
                data.cannot_verify = true;
            }
            /// Some functions read mutable external state named by an argument rather than by a table
            /// expression, so the object they depend on never shows up as a table identifier here:
            /// `dictGet('db.dict', ...)` and friends read a dictionary (which has no modification hash at
            /// all), `joinGet('db.j', ...)` reads a `Join` table, and `eval` runs an opaque query text.
            /// This visitor runs on the unrewritten AST - before `MarkTableIdentifiersVisitor` could turn
            /// any identifier-spelled argument into an `ASTTableIdentifier` - and the documented quoted
            /// spellings stay literals in any case, so fail closed.
            else if (functionIsDictGet(function->name) || functionIsJoinGet(function->name) || function->name == "eval")
            {
                data.cannot_verify = true;
            }
            /// `x IN table_name` reads a table (or a `Set`) spelled as a bare identifier, which is
            /// likewise not an `ASTTableIdentifier` in the unrewritten AST. The identifier can also be a
            /// column, and the two cannot be told apart without resolving names, so fail closed on any
            /// identifier on the right-hand side. Subqueries and literal tuples are unaffected.
            else if (functionIsInOrGlobalInOperator(function->name))
            {
                if (function->arguments && function->arguments->children.size() == 2
                    && function->arguments->children[1]->as<ASTIdentifier>()
                    && !function->arguments->children[1]->as<ASTTableIdentifier>())
                    data.cannot_verify = true;
            }
        }
    }
};

using HasNonDeterministicFunctionsVisitor = InDepthNodeVisitor<HasNonDeterministicFunctionsMatcher, true>;
using HasSystemTablesVisitor = InDepthNodeVisitor<HasSystemTablesMatcher, true>;
using CollectReferencedTablesVisitor = InDepthNodeVisitor<CollectReferencedTablesMatcher, true>;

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
static bool astContainsNonDeterministicFunctions(ASTPtr ast, ContextPtr context, bool check_niladic_identifiers = false)
{
    HasNonDeterministicFunctionsMatcher::Data finder_data{.context = context, .check_niladic_identifiers = check_niladic_identifiers};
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

/// Computes the folded modification hash of a single referenced table. View-like wrappers are looked
/// through by their own `getModificationHash` (`StorageView` hashes the tables behind its stored SELECT,
/// `StorageMaterializedView` hashes its target table), so that the same value also appears in
/// `system.tables.modification_hash` and is seen by wrapper engines (`Merge`, `Distributed`). Engines
/// that do not override `getModificationHash` (e.g. `WindowView`, `LiveView`) yield nullopt (fail closed).
bool columnExpressionsMayChangeWithoutTable(const StoragePtr & storage, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    /// A `DEFAULT` / `MATERIALIZED` expression is evaluated by a read only for the parts that do not store
    /// the column (e.g. after `ALTER TABLE ... ADD COLUMN`). For `MergeTree` the active parts tell whether
    /// any of them lacks it; the parts can change after this check, but that changes the hash of the table
    /// as well. Other storages are assumed to evaluate the expression.
    const auto merge_tree = castStorage<const MergeTreeData>(storage, DeferredTable::Load);
    std::optional<MergeTreeData::DataPartsVector> parts;
    auto is_stored_in_every_part = [&](const String & column_name)
    {
        if (!merge_tree)
            return false;
        if (!parts)
            parts = merge_tree->getDataPartsVectorForInternalUsage();
        return std::ranges::all_of(*parts, [&](const auto & part) { return part->getColumnPosition(column_name).has_value(); });
    };

    const auto & columns = metadata.getColumns();
    /// Expressions that a read can evaluate: every `ALIAS`, and the `DEFAULT` / `MATERIALIZED` columns
    /// that are missing in some part.
    NamesAndTypesList evaluated_expressions;
    for (const auto & column : columns)
    {
        if (!column.default_desc.expression)
            continue;
        if (column.default_desc.kind != ColumnDefaultKind::Alias && is_stored_in_every_part(column.name))
            continue;
        if (column.default_desc.kind == ColumnDefaultKind::Default || column.default_desc.kind == ColumnDefaultKind::Materialized
            || column.default_desc.kind == ColumnDefaultKind::Alias)
            evaluated_expressions.emplace_back(column.name, column.type);
        /// The expression is not part of the query, so a dictionary, the clock or another table it reads
        /// would not be seen by the query walk. Fail closed on such an expression: the hash of this table
        /// does not cover their changes.
        if (astContainsNonDeterministicFunctions(column.default_desc.expression, context, /*check_niladic_identifiers=*/ true))
            return true;
        CollectReferencedTablesMatcher::Data expression_tables;
        ASTPtr expression = column.default_desc.expression->clone();
        CollectReferencedTablesVisitor(expression_tables).visit(expression);
        if (expression_tables.cannot_verify || !expression_tables.table_ids.empty())
            return true;
    }

    /// The text of an expression does not tell the determinism of some functions: the overload resolver of
    /// `arrayReduce('groupArraySample(1)', ...)` is deterministic, the function it builds is not. The reader
    /// resolves a missing `DEFAULT` / `MATERIALIZED` column on its own (`evaluateMissingDefaults`), so resolve
    /// these defaults the same way. An `ALIAS` is expanded into the query and checked by the planner when the
    /// table is read locally, but not when it is read behind a wrapper: the initiator of a `Distributed` query
    /// analyzes only the schema of the `Distributed` table, where the column can be an ordinary one, while the
    /// shard that expands the alias has no consistency capture to mark. This probe is what the shard reports
    /// through `system.tables.modification_hash`, so resolve the aliases here as well.
    if (!evaluated_expressions.empty())
    {
        Block header;
        for (const auto & column : columns.getAllPhysical())
            if (!evaluated_expressions.contains(column.name))
                header.insert(ColumnWithTypeAndName(column.type, column.name));

        QueryTreeNodePtr resolved_defaults;
        try
        {
            resolved_defaults = resolveMissingDefaults(header, evaluated_expressions, columns, context);
        }
        catch (...)
        {
            /// Ok to ignore: a default that does not resolve cannot be verified, so fail closed. The read
            /// reports the error itself.
            return true;
        }
        if (queryTreeHasNonDeterministicFunction(resolved_defaults))
            return true;
    }
    return false;
}

std::optional<UInt128> computeTableModificationHashForConsistency(const StorageID & table_id, ContextPtr context)
{
    /// Resolve through the context so that an unqualified name picks the same table the query will
    /// actually read - in particular a temporary or external table that shadows a permanent one, not
    /// just `current_database.<name>`.
    StorageID resolved_id = StorageID::createEmpty();
    try
    {
        resolved_id = context->resolveStorageID(table_id);
    }
    catch (...)
    {
        /// Ok to ignore: could not resolve a referenced table, so we cannot verify consistency and
        /// conservatively bail out.
        return {};
    }

    auto storage = DatabaseCatalog::instance().tryGetTable(resolved_id, context);
    if (!storage)
        return {};

    auto metadata = storage->getInMemoryMetadataPtr(context, false);

    /// `getModificationHash` is computed here, before the query's regular access checks in the
    /// interpreter/planner. For external engines (`URL`, object storage, `Distributed`) it performs
    /// credentialed I/O - an HTTP request, an object listing, a remote `system.tables` query. Only
    /// probe a table the current user is allowed to read; otherwise bail out so the cache is bypassed
    /// (fail closed) and the query is rejected later by the normal access check with the usual error.
    /// It requires `SELECT` on every column, because a cache hit skips the column checks of the planner,
    /// see `canComputeModificationHash`.
    /// "The current user" is the user of the context the read will actually run under: a view with
    /// `SQL SECURITY DEFINER` / `NONE` recurses into here with its own effective context, so the tables
    /// behind it are probed with the grants (and row policies) the read applies, not the invoker's. See
    /// `StorageView::getModificationHash`.
    if (!canComputeModificationHash(context, resolved_id.database_name, resolved_id.table_name, metadata->getColumns()))
        return {};

    /// The expressions of the columns that a read can evaluate (`ALIAS`, and `DEFAULT` / `MATERIALIZED`
    /// of the columns missing in old parts) are checked by `getModificationHashWithRefreshedMetadata`
    /// below, the entry point shared with the probes of the wrapper engines.

    /// A row policy filters what the current user reads from the table without the table itself
    /// changing, so an unchanged table hash is not proof that the result is unchanged: an
    /// `ALTER ROW POLICY` (or a `CREATE`/`DROP` of one) changes the result while every referenced table
    /// stays the same, and the cache key only folds the user and role IDs, not the policy. Fail closed
    /// on any non-trivial `SELECT` filter in the reading context. (Folding the filter into the hash
    /// instead would have to recurse into the tables the filter's subqueries reference - which can
    /// have policies of their own - so bailing out is the safe choice.) A filter that is literally
    /// always true does not affect the result and is deliberately not counted: when it is later
    /// altered to a real condition, the filter becomes non-trivial and this check starts failing
    /// closed, so no stale entry can be served across the change in either direction.
    if (auto row_policy_filter = context->getRowPolicyFilter(resolved_id.database_name, resolved_id.table_name, RowPolicyFilterType::SELECT_FILTER);
        row_policy_filter && !row_policy_filter->isAlwaysTrue())
        return {};

    /// Refreshes lazily applied external metadata first, so that the hash computed before the query
    /// reads the table agrees with the one computed at finalization, after the read has performed that
    /// update. Runs after the access check above because it may perform credentialed I/O (an object
    /// listing).
    std::optional<UInt128> table_hash = getModificationHashWithRefreshedMetadata(storage, context);

    if (!table_hash)
        return {}; /// The referenced table cannot tell whether it changed.

    /// Fold the resolved table identity (including the UUID, which distinguishes a temporary table or
    /// a re-created table from a same-named permanent one) so that distinct tables do not cancel out.
    SipHash per_table;
    per_table.update(resolved_id.database_name);
    per_table.update(resolved_id.table_name);
    per_table.update(resolved_id.uuid);
    per_table.update(*table_hash);

    return per_table.get128();
}

/// Substitutes the CTEs into `ast` in place, the same way the interpreter does. The context-aware
/// expansion applies each subquery's own `SETTINGS`, so a CTE is not substituted into a subquery that
/// does not see it (`enable_global_with_statement = 0`): there the name refers to a real table.
static void expandCommonTableExpressions(ASTPtr & ast, const ContextPtr & context)
{
    ExpandedASTBudget budget(context->getSettingsRef()[Setting::max_expanded_ast_elements], *ast);
    ApplyWithSubqueryVisitor::visit(ast, context, budget);
}

namespace
{
bool isSettingIgnoredInQueryResultCache(const String & setting_name);
}

/// Whether a `SETTINGS` clause anywhere in `ast` sets a value different from `settings`. The tables of
/// the whole AST are probed with one context, while the analyzer plans a subquery with its own
/// `SETTINGS` under a separate context, so the probe would not see that scope: for example, a
/// subquery's `prefer_localhost_replica = 0` makes a `Distributed` table read its local shard over TCP,
/// under the profile of the shard's user, while the probe takes the in-process branch. The settings of
/// the root, already applied to `settings` by the caller, compare equal and do not count. Settings that
/// change neither the rows nor the read (the query cache ones, `log_comment`, ...) are ignored, and the
/// filters of `additional_table_filters` / `additional_result_filter` are hashed with their own
/// dependencies (see `collectFiltersFromQuerySettings`). A setting whose value cannot be compared counts
/// as different, so the caller fails closed.
static bool astHasScopeSettingsDifferentFromContext(const IAST & ast, const Settings & settings)
{
    for (const auto & child : ast.children)
        if (astHasScopeSettingsDifferentFromContext(*child, settings))
            return true;

    const auto * set_query = ast.as<ASTSetQuery>();
    if (!set_query)
        return false;

    for (const auto & change : set_query->changes)
    {
        if (change.name == "additional_table_filters" || change.name == "additional_result_filter"
            || isSettingIgnoredInQueryResultCache(change.name))
            continue;

        try
        {
            if (Settings::castValueUtil(change.name, change.value) != settings.get(change.name))
                return true;
        }
        catch (...)
        {
            /// Ok to ignore: e.g. `profile` or an unknown setting, which the query itself rejects later;
            /// its effect on the scope cannot be compared, so report a difference and fail closed.
            return true;
        }
    }

    /// `SETTINGS name = DEFAULT` is stored separately and resets the setting in the nested context.
    for (const auto & name : set_query->default_settings)
    {
        if (name == "additional_table_filters" || name == "additional_result_filter" || isSettingIgnoredInQueryResultCache(name))
            continue;

        try
        {
            Settings reset_settings = settings;
            reset_settings.setDefaultValue(name);
            if (reset_settings.get(name) != settings.get(name))
                return true;
        }
        catch (...)
        {
            /// Ok to ignore: an unknown setting, which the query itself rejects later; fail closed.
            return true;
        }
    }
    return false;
}

static std::optional<UInt128> computeReferencedTablesModificationHashImpl(ASTPtr ast, ContextPtr context)
{
    /// Expand CTEs first, the same way the interpreter does, so that in
    /// `WITH q AS (SELECT ... FROM t) SELECT ... FROM q` the reference `q` is not mistaken for a real
    /// (or temporary) table of the same name: the walker below must see the base tables the query will
    /// actually read. The caller passes a throwaway copy of the AST, so in-place expansion is fine.
    try
    {
        expandCommonTableExpressions(ast, context);
    }
    catch (...)
    {
        /// E.g. `WITH RECURSIVE` with the old analyzer; the query itself will throw the same error
        /// later, so just report that consistency cannot be verified.
        return {};
    }

    /// A non-deterministic function (`now64`, `rand`, a SQL UDF, ...) changes the result without any
    /// referenced table changing, so an unchanged set of referenced tables is not proof that the result
    /// is unchanged - fail closed. This also covers a view whose stored SELECT uses such a function and
    /// is reached through the view-transparent path (`StorageView::getModificationHash` recurses into
    /// here with the view's stored SELECT).
    /// A niladic function can also be spelled without parentheses (`CURRENT_TIMESTAMP`), as a bare identifier.
    if (astContainsNonDeterministicFunctions(ast, context, /*check_niladic_identifiers=*/ true))
        return {};

    CollectReferencedTablesMatcher::Data finder_data;
    CollectReferencedTablesVisitor(finder_data).visit(ast);

    /// The query uses a table function or another construct we cannot resolve - we cannot guarantee
    /// consistency.
    if (finder_data.cannot_verify)
        return {};

    std::vector<UInt128> table_hashes;
    for (const auto & table_id : finder_data.table_ids)
    {
        auto table_hash = computeTableModificationHashForConsistency(table_id, context);
        if (!table_hash)
            return {};
        table_hashes.push_back(*table_hash);
    }

    /// Combine in a deterministic, order-independent way.
    std::sort(table_hashes.begin(), table_hashes.end());

    SipHash hash;
    hash.update(table_hashes.size());
    for (const auto & table_hash : table_hashes)
        hash.update(table_hash);
    return hash.get128();
}

static bool collectFiltersFromQuerySettings(
    const IAST & ast,
    const Settings & settings,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names = nullptr,
    bool fail_on_profile = true);

/// Parses the filter expressions a query inherits from settings rather than from its own text:
/// every value of `additional_table_filters` and the `additional_result_filter` expression. They are
/// applied by the interpreter/planner only after the referenced-tables walk runs, and they can contain
/// subqueries (e.g. `x IN (SELECT x FROM t2)`) whose tables never appear in the query AST, so the walk
/// has to see them too. A filter can carry filters of its own in the `SETTINGS` clause of a subquery,
/// so these are collected as well. Returns false when a filter cannot be parsed (the query itself will
/// fail on it later with the same error) - the caller then fails closed.
static bool parseFilterASTsInjectedFromSettings(
    ContextPtr context,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names = nullptr,
    bool include_additional_result_filter = true)
{
    const Settings & settings = context->getSettingsRef();

    try
    {
        auto parse_filter = [&](const String & filter)
        {
            ParserExpression parser;
            ASTPtr filter_ast = parseQuery(
                parser,
                filter.data(),
                filter.data() + filter.size(),
                "additional filter",
                settings[Setting::max_query_size],
                settings[Setting::max_parser_depth],
                settings[Setting::max_parser_backtracks]);
            filter_asts.push_back(filter_ast);
            return collectFiltersFromQuerySettings(*filter_ast, settings, filter_asts, additional_table_filters_matchable_names);
        };

        /// Without the set of names the query can reach, all entries are collected: hashing a superset
        /// is conservative - it can only produce extra cache misses, never a stale hit.
        for (const auto & entry : settings[Setting::additional_table_filters].value)
        {
            const auto & tuple = entry.safeGet<Tuple>();
            if (additional_table_filters_matchable_names && !additional_table_filters_matchable_names->contains(tuple.at(0).safeGet<String>()))
                continue;
            if (!parse_filter(tuple.at(1).safeGet<String>()))
                return false;
        }

        const String & additional_result_filter = settings[Setting::additional_result_filter];
        if (include_additional_result_filter && !additional_result_filter.empty() && !parse_filter(additional_result_filter))
            return false;
    }
    catch (...)
    {
        /// A filter that fails to parse cannot be analyzed for table dependencies,
        /// so fail closed - the caller disables the consistency optimization. Ok.
        return false;
    }

    return true;
}

NameSet getNamesMatchableByAdditionalTableFilters(const StorageID & storage_id, const ContextPtr & context)
{
    NameSet names{storage_id.getFullNameNotQuoted()};
    if (storage_id.getDatabaseName() == context->getCurrentDatabase())
        names.insert(storage_id.getTableName());
    return names;
}

static bool collectNamesMatchableByAdditionalTableFiltersImpl(ASTPtr ast, const ContextPtr & context, NameSet & names, size_t depth);

/// Adds the names an `additional_table_filters` key can match for `table_id` - the table name, but only
/// when the table is in the current database (the same rule as the planner and the interpreter), and the
/// qualified name - and recurses into the tables the storage reads itself. Returns false when that set
/// cannot be enumerated.
static bool collectTableNamesMatchableByAdditionalTableFilters(const StorageID & table_id, const ContextPtr & context, NameSet & names, size_t depth)
{
    StorageID resolved_id = StorageID::createEmpty();
    try
    {
        resolved_id = context->resolveStorageID(table_id);
    }
    catch (...)
    {
        /// Ok to ignore: an unresolved table leaves the set unknown, and the caller hashes all entries.
        return false;
    }

    auto storage = DatabaseCatalog::instance().tryGetTable(resolved_id, context);
    if (!storage)
        return false;

    names.merge(getNamesMatchableByAdditionalTableFilters(storage->getStorageID(), context));

    /// The filters propagate only into the query behind a view whose body runs with the caller's settings:
    /// an `INVOKER` or legacy view. `getSQLSecurityOverriddenContext` removes the caller's
    /// `additional_table_filters` for a `DEFINER` / `NONE` body, so the tables it reads cannot match an
    /// entry (the definer's own filters are accounted for by `StorageView::getModificationHash`).
    if (typeid_cast<const StorageView *>(storage.get()))
    {
        auto metadata = storage->getInMemoryMetadataPtr(context, false);
        if (metadata->sql_security_type && *metadata->sql_security_type != SQLSecurityType::INVOKER)
            return true;
        const auto & inner_query = metadata->getSelectQuery().inner_query;
        return inner_query && collectNamesMatchableByAdditionalTableFiltersImpl(inner_query->clone(), context, names, depth + 1);
    }
    /// A read of a materialized view is pushed straight into the target storage, which does not apply
    /// the filters keyed by the target table, so only the names of the materialized view itself can match.
    if (typeid_cast<const StorageMaterializedView *>(storage.get()))
        return true;

    /// Storages known to read no other table: they read only their own data, files or URLs. Anything else
    /// (`Merge`, `Distributed`, `Buffer`, ...) may read tables that are not named here, locally or on
    /// another server, so the set is unknown.
    /// The query names this table, so loading a lazily attached one is the expected cost.
    return castStorage<const MergeTreeData>(storage, DeferredTable::Load)
        || castStorage<const StorageMemory>(storage, DeferredTable::Load)
        || castStorage<const StorageLog>(storage, DeferredTable::Load)
        || castStorage<const StorageStripeLog>(storage, DeferredTable::Load)
        || castStorage<const StorageFile>(storage, DeferredTable::Load)
        || castStorage<const IStorageURLBase>(storage, DeferredTable::Load)
        || castStorage<const StorageObjectStorage>(storage, DeferredTable::Load);
}

static bool collectNamesMatchableByAdditionalTableFiltersImpl(ASTPtr ast, const ContextPtr & context, NameSet & names, size_t depth)
{
    static constexpr size_t max_view_nesting_depth = 32;
    if (depth > max_view_nesting_depth)
        return false;

    /// The same CTE expansion as `computeReferencedTablesModificationHashImpl`, so that a CTE name is
    /// not resolved as a table.
    try
    {
        expandCommonTableExpressions(ast, context);
    }
    catch (...)
    {
        /// Ok to ignore: the set stays unknown and the caller hashes all entries.
        return false;
    }

    CollectReferencedTablesMatcher::Data finder_data;
    CollectReferencedTablesVisitor(finder_data).visit(ast);
    if (finder_data.cannot_verify)
        return false;

    names.insert(finder_data.table_expression_aliases.begin(), finder_data.table_expression_aliases.end());
    for (const auto & table_id : finder_data.table_ids)
        if (!collectTableNamesMatchableByAdditionalTableFilters(table_id, context, names, depth))
            return false;
    return true;
}

/// Collects the filter expressions of the `additional_table_filters` entries and the
/// `additional_result_filter` in the `SETTINGS` clauses of `ast` itself (e.g. the stored query of a view,
/// or a subquery). Unlike the filters of the query's context, they are not visible through
/// `parseFilterASTsInjectedFromSettings`. A collected filter can carry filters of its own in the `SETTINGS`
/// clause of a subquery, so it is walked the same way. With `additional_table_filters_matchable_names`, only
/// the `additional_table_filters` entries keyed by one of these names are collected. Returns false when one
/// cannot be parsed or has an unexpected shape, or, with `fail_on_profile`, when a `SETTINGS` clause applies
/// a settings `profile`.
static bool collectFiltersFromQuerySettings(
    const IAST & ast,
    const Settings & settings,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names,
    bool fail_on_profile)
{
    for (const auto & child : ast.children)
        if (!collectFiltersFromQuerySettings(*child, settings, filter_asts, additional_table_filters_matchable_names, fail_on_profile))
            return false;

    const auto * set_query = ast.as<ASTSetQuery>();
    if (!set_query)
        return true;

    try
    {
        auto parse_filter = [&](const String & filter)
        {
            ParserExpression parser;
            ASTPtr filter_ast = parseQuery(
                parser,
                filter.data(),
                filter.data() + filter.size(),
                "additional filter",
                settings[Setting::max_query_size],
                settings[Setting::max_parser_depth],
                settings[Setting::max_parser_backtracks]);
            filter_asts.push_back(filter_ast);
            return collectFiltersFromQuerySettings(*filter_ast, settings, filter_asts, additional_table_filters_matchable_names, fail_on_profile);
        };

        for (const auto & change : set_query->changes)
        {
            /// `profile` applies the settings of a settings profile to this scope, which can include filters
            /// that neither the query text nor the outer context shows. They cannot be analyzed here.
            if (fail_on_profile && change.name == "profile")
                return false;
            if (change.name == "additional_result_filter")
            {
                if (change.value.getType() != Field::Types::String)
                    return false;
                const auto & filter = change.value.safeGet<String>();
                if (!filter.empty() && !parse_filter(filter))
                    return false;
                continue;
            }
            if (change.name != "additional_table_filters")
                continue;
            if (change.value.getType() != Field::Types::Map)
                return false;
            for (const auto & entry : change.value.safeGet<Map>())
            {
                const auto & tuple = entry.safeGet<Tuple>();
                if (additional_table_filters_matchable_names && !additional_table_filters_matchable_names->contains(tuple.at(0).safeGet<String>()))
                    continue;
                if (!parse_filter(tuple.at(1).safeGet<String>()))
                    return false;
            }
        }
    }
    catch (...)
    {
        /// Ok to ignore: a filter that cannot be analyzed leaves the set unknown, and the caller treats
        /// every entry as applicable.
        return false;
    }
    return true;
}

std::optional<NameSet> collectNamesMatchableByAdditionalTableFilters(
    ASTPtr ast, ContextPtr context, const NameSet * seed_names, bool include_additional_result_filter)
{
    const Settings & settings = context->getSettingsRef();

    /// The filters given in the query's own `SETTINGS` clauses (e.g. in the stored query of a view) are
    /// matched against the same names, and their subqueries are planned with them too.
    ASTs query_filter_roots;
    if (ast && !collectFiltersFromQuerySettings(*ast, settings, query_filter_roots))
        return {};

    NameSet names;
    if (seed_names)
        names = *seed_names;

    if (settings[Setting::additional_table_filters].value.empty() && query_filter_roots.empty())
        return names;

    if (ast && !collectNamesMatchableByAdditionalTableFiltersImpl(ast->clone(), context, names, /*depth=*/ 0))
        return {};

    /// The filters themselves are planned with the same settings, so a table read by the subquery of a
    /// filter that applies can match an entry as well. Only the filters keyed by an already collected
    /// name (including the seed names, e.g. of a view whose own entry applies to the rows it returns, so
    /// the closure also covers the filters reachable only through that entry), and
    /// `additional_result_filter`, which always applies (unless the caller says it is not applied to the
    /// read, see `include_additional_result_filter`), are walked, until the set stops growing: a filter
    /// of an unrelated table never runs, so the tables it reads cannot match anything.
    static constexpr size_t max_iterations = 32;
    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration == max_iterations)
            return {};

        ASTs filters;
        if (!parseFilterASTsInjectedFromSettings(context, filters, &names, include_additional_result_filter))
            return {};
        if (ast && !collectFiltersFromQuerySettings(*ast, settings, filters, &names))
            return {};

        const size_t names_before = names.size();
        for (const auto & filter : filters)
            if (!collectNamesMatchableByAdditionalTableFiltersImpl(filter->clone(), context, names, /*depth=*/ 0))
                return {};
        if (names.size() == names_before)
            return names;
    }
}

/// Does the filter expression use an aggregate function that can be non-deterministic? The text check
/// (`astContainsNonDeterministicFunctions`) does not see it: the overload resolver of
/// `arrayReduce('groupArraySample(1)', ...)` is deterministic, the function it builds is not, and an unseeded
/// aggregate function such as `groupArraySample(1)(x)` in a subquery is not a regular function at all. The
/// planner checks the resolved filter of the query it plans (`buildFilterQueryTree`), but a filter applied
/// behind a view boundary, or seen through `system.tables.modification_hash`, is never resolved there. The
/// filter is not resolved here either - its columns belong to the table it is applied to - so the aggregate
/// function is built from its name and parameters with `UInt64` arguments: its determinism depends only on
/// them. A function that cannot be built that way is assumed non-deterministic (fail closed).
static bool astHasPossiblyNonDeterministicAggregateFunction(const IAST & ast, const ContextPtr & context)
{
    const auto & factory = AggregateFunctionFactory::instance();

    auto is_non_deterministic = [&](const String & name, const Array & parameters, size_t num_arguments)
    {
        try
        {
            DataTypes argument_types(num_arguments, make_intrusive<DataTypeUInt64>());
            AggregateFunctionProperties properties;
            return !factory.get(name, NullsAction::EMPTY, argument_types, parameters, properties)->isDeterministic();
        }
        catch (...)
        {
            /// Ok to fail closed: the function cannot be built without the actual argument types.
            return true;
        }
    };

    if (const auto * function = ast.as<ASTFunction>())
    {
        const size_t num_arguments = function->arguments ? function->arguments->children.size() : 0;
        /// The functions that build an aggregate function from its name, and the number of their arguments
        /// before the arguments of the aggregate function.
        const String lower_name = Poco::toLower(function->name);
        size_t leading_arguments = 0;
        if (lower_name == "arrayreduce" || lower_name == "initializeaggregation")
            leading_arguments = 1;
        else if (lower_name == "arrayreduceinranges")
            leading_arguments = 2;

        if (leading_arguments)
        {
            if (num_arguments < leading_arguments)
                return true;
            const auto * name_literal = function->arguments->children.front()->as<ASTLiteral>();
            if (!name_literal || name_literal->value.getType() != Field::Types::String)
                return true;
            try
            {
                String aggregate_function_name;
                Array parameters;
                getAggregateFunctionNameAndParametersArray(
                    name_literal->value.safeGet<String>(), aggregate_function_name, parameters, "modification hash", context);
                if (is_non_deterministic(aggregate_function_name, parameters, num_arguments - leading_arguments))
                    return true;
            }
            catch (...)
            {
                /// Ok to fail closed: the query reports the error itself.
                return true;
            }
        }
        else if (factory.isAggregateFunctionName(function->name))
        {
            Array parameters;
            if (function->parameters)
            {
                try
                {
                    parameters = getAggregateFunctionParametersArray(function->parameters, "modification hash", context);
                }
                catch (...)
                {
                    /// Ok to fail closed: the query reports the error itself.
                    return true;
                }
            }
            if (is_non_deterministic(function->name, parameters, num_arguments))
                return true;
        }
    }
    else if (const auto * apply = ast.as<ASTColumnsApplyTransformer>(); apply && !apply->lambda)
    {
        /// `SELECT * APPLY(groupArraySample(1)) FROM t` keeps the function only as `func_name`, which is not a node
        /// of the tree; the function is applied to each column, so it has one argument.
        if (factory.isAggregateFunctionName(apply->func_name))
        {
            Array parameters;
            if (apply->parameters)
            {
                try
                {
                    parameters = getAggregateFunctionParametersArray(apply->parameters, "modification hash", context);
                }
                catch (...)
                {
                    /// Ok to fail closed: the query reports the error itself.
                    return true;
                }
            }
            if (is_non_deterministic(apply->func_name, parameters, 1))
                return true;
        }
    }

    for (const auto & child : ast.children)
        if (astHasPossiblyNonDeterministicAggregateFunction(*child, context))
            return true;

    return false;
}

/// Does the filter read a table with `STREAM` (in a subquery: `x IN (SELECT x FROM t STREAM BOUNDED)`)? Such a
/// read covers only the safe streaming prefix, which can grow without any change of the active parts that
/// the modification hash covers, the same as a `STREAM` read of the query itself (see `Planner`).
static bool astHasStreamRead(const IAST & ast)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->stream_settings)
        return true;

    for (const auto & child : ast.children)
        if (astHasStreamRead(*child))
            return true;

    return false;
}

/// Hashes the dependencies of the given filters, applying the same rules as to the query itself (fail
/// closed on non-deterministic functions, `dictGet`-like calls, SQL UDFs, ...). Their hashes are sorted
/// (keeping multiplicity) the same way as the per-table hashes: they only capture the state of the tables
/// the filters read. The order of the entries, which decides the first one matching a table, is captured
/// by the settings themselves (the caller's cache key, or `updateHashWithRowAffectingSettings`).
static std::optional<std::vector<UInt128>> computeFiltersModificationHashes(const ASTs & filter_asts, const ContextPtr & context)
{
    std::vector<UInt128> filter_hashes;
    filter_hashes.reserve(filter_asts.size());
    for (const auto & filter_ast : filter_asts)
    {
        /// A subquery of the filter (`x IN (SELECT ... SETTINGS ...)`) is planned under its own settings
        /// too, the same as a subquery of the query itself. See `astHasScopeSettingsDifferentFromContext`.
        if (astHasScopeSettingsDifferentFromContext(*filter_ast, context->getSettingsRef()))
            return {};

        if (astHasPossiblyNonDeterministicAggregateFunction(*filter_ast, context))
            return {};

        if (astHasStreamRead(*filter_ast))
            return {};

        auto filter_hash = computeReferencedTablesModificationHashImpl(filter_ast->clone(), context);
        if (!filter_hash)
            return {};
        filter_hashes.push_back(*filter_hash);
    }
    std::sort(filter_hashes.begin(), filter_hashes.end());
    return filter_hashes;
}

std::optional<UInt128> computeAdditionalFiltersModificationHash(ContextPtr context, const NameSet & seed_names, NameSet & matchable_names)
{
    /// The storage that calls this pushes its read straight into another storage, without a planner of
    /// its own, so `additional_result_filter` of `context` is never applied to that read (the planner
    /// of the reading query applies the filter of its own settings, and hashes it itself).
    auto names = collectNamesMatchableByAdditionalTableFilters(nullptr, context, &seed_names, /*include_additional_result_filter=*/ false);
    if (!names)
        return {};

    ASTs filter_asts;
    if (!parseFilterASTsInjectedFromSettings(context, filter_asts, &*names, /*include_additional_result_filter=*/ false))
        return {};

    auto filter_hashes = computeFiltersModificationHashes(filter_asts, context);
    if (!filter_hashes)
        return {};

    SipHash hash;
    hash.update(filter_hashes->size());
    for (const auto & filter_hash : *filter_hashes)
        hash.update(filter_hash);

    matchable_names = std::move(*names);
    return hash.get128();
}

std::optional<UInt128> computeQueryReferencedTablesModificationHash(ASTPtr ast, ContextPtr context, const NameSet * extra_matchable_names)
{
    /// Inside a transaction the read uses the transaction's snapshot, while this walk samples each
    /// table's live state (`MergeTree` hashes its current active part set, not the transaction-visible
    /// one). The two can diverge for the whole duration of the query - a commit from another session
    /// after `BEGIN TRANSACTION` moves the live state to `H1` while this query still reads the `H0`
    /// snapshot - so the query could hit an existing `H1` cache entry or store its `H0` result under the
    /// `H1` key, and the pre/post finalization recheck cannot notice because the divergence is stable
    /// across the read. Fail closed until the hash is made transaction-snapshot-aware: the consistent
    /// query cache is bypassed and `REFRESH ... IF CHANGED` refreshes unconditionally.
    if (context->getCurrentTransaction())
        return {};

    /// `implicit_transaction` starts the transaction only later, on the cache-miss path (after the
    /// cache probe that calls into here), so at probe time `getCurrentTransaction` is still null even
    /// though the read itself will run on a transaction snapshot. That is the same live-state-vs-snapshot
    /// divergence as above - a cache entry created outside a transaction could be served to a query that
    /// would have read a different snapshot - so fail closed as if the transaction had already begun.
    if (context->getSettingsRef()[Setting::implicit_transaction])
        return {};

    /// The planner found a function in the analyzed query whose result can change while every referenced
    /// table stays the same (see `QueryConsumedObjectSets::markNonDeterministic`). This makes the check at
    /// finalization fail, so the result is not stored.
    if (auto consumed_object_sets = context->getQueryConsumedObjectSets(); consumed_object_sets && consumed_object_sets->isNonDeterministic())
        return {};

    /// A subquery planned under its own settings would be probed under the wrong ones. See
    /// `astHasScopeSettingsDifferentFromContext`.
    if (astHasScopeSettingsDifferentFromContext(*ast, context->getSettingsRef()))
        return {};

    /// Only the `additional_table_filters` entries that can apply to a table the query reads take part,
    /// so that an entry for an unrelated table does not move the hash.
    auto matchable_names = collectNamesMatchableByAdditionalTableFilters(ast, context, extra_matchable_names);

    ASTs filter_asts;
    if (!parseFilterASTsInjectedFromSettings(context, filter_asts, matchable_names ? &*matchable_names : nullptr))
        return {};

    /// The filters in the query's own `SETTINGS` clauses (e.g. of a view's stored query) can read tables
    /// that the query text never names, so their dependencies take part too, with the same matching rule.
    if (!collectFiltersFromQuerySettings(*ast, context->getSettingsRef(), filter_asts, matchable_names ? &*matchable_names : nullptr))
        return {};

    /// The CTE expansion inside mutates the AST, so work on a copy.
    auto query_hash = computeReferencedTablesModificationHashImpl(ast->clone(), context);
    if (!query_hash)
        return {};

    if (filter_asts.empty())
        return query_hash;

    /// Fold the dependencies of the injected filters into the query's own hash.
    auto filter_hashes = computeFiltersModificationHashes(filter_asts, context);
    if (!filter_hashes)
        return {};

    SipHash combined;
    combined.update(*query_hash);
    for (const auto & filter_hash : *filter_hashes)
        combined.update(filter_hash);
    return combined.get128();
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
        /// The filters injected through `additional_table_filters` / `additional_result_filter` are part
        /// of the query the server runs, so the checks below have to see them too: a non-deterministic
        /// function or a system table hidden in such a filter makes the result just as unfit for caching
        /// as one in the query text, and the filter's own text is the same on every run, so an entry
        /// written from it would be served again. Only the `additional_table_filters` entries that can apply
        /// to a table the query reads are checked, the same as in `computeQueryReferencedTablesModificationHash`,
        /// so that a filter for an unrelated table does not make the query uncachable. When that set of
        /// names is unknown, all entries are checked.
        const auto matchable_names = collectNamesMatchableByAdditionalTableFilters(ast, context);
        const NameSet * matchable_names_ptr = matchable_names ? &*matchable_names : nullptr;
        ASTs asts_to_check{ast};
        if (!parseFilterASTsInjectedFromSettings(context, asts_to_check, matchable_names_ptr))
            return false; /// A filter we cannot parse cannot be checked - fail closed.
        /// The same applies to the filters in the query's own `SETTINGS` clauses, e.g. of a subquery. A settings
        /// `profile` applied by such a clause does not make the query uncachable here: the ordinary query cache
        /// does not see the filters of the profiles applied by the user's context either, and the non-determinism
        /// check below judges `obfuscate` by the seed the profile sets. The consistency check
        /// (`query_cache_use_only_when_data_was_not_changed`) fails closed for such a profile on its own.
        if (!collectFiltersFromQuerySettings(*ast, settings, asts_to_check, matchable_names_ptr, /*fail_on_profile=*/ false))
            return false;

        bool ast_contains_nondeterministic_functions = false;
        bool ast_contains_system_tables = false;
        for (const auto & ast_to_check : asts_to_check)
        {
            ast_contains_nondeterministic_functions |= astContainsNonDeterministicFunctions(ast_to_check, context);
            ast_contains_system_tables |= astContainsSystemTables(ast_to_check, context);
        }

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

std::pair<IASTHash, String> calculateASTHashAndQueryString(
    ASTPtr ast, const String & current_database, const Settings & settings, const StorageLimitsList * subquery_limits,
    std::optional<UInt128> referenced_tables_modification_hash)
{
    ast = ast->clone();
    if (subquery_limits)
        ast = removeTableAliases(ast);
    /// Keep the cache-related `SETTINGS` in the query displayed by `system.query_cache`.
    auto query_string = ast->formatForLogging();
    ast = removeQueryResultCacheSettings(ast);

    /// Hash the AST, we must consider aliases (issue #56258)
    SipHash hash;
    ast->updateTreeHash(hash, /*ignore_aliases=*/ false);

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

    /// When `query_cache_use_only_when_data_was_not_changed` is enabled, the combined modification hash of
    /// the referenced tables is folded into the key. As a result, a cached entry can only be found while
    /// the data behind the query is unchanged - once any referenced table changes, the key changes too and
    /// the query is recomputed.
    if (referenced_tables_modification_hash)
        hash.update(*referenced_tables_modification_hash);

    return {getSipHash128AsPair(hash), std::move(query_string)};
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
    const StorageLimitsList * subquery_limits,
    std::optional<UInt128> referenced_tables_modification_hash_)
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
    auto [hash, qs] = calculateASTHashAndQueryString(ast_, current_database, settings, subquery_limits, referenced_tables_modification_hash_);
    ast_hash = hash;
    query_string = std::move(qs);
}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    const StorageLimitsList * subquery_limits,
    std::optional<UInt128> referenced_tables_modification_hash_)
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
            subquery_limits,
            referenced_tables_modification_hash_)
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
    , key(key_)
    , max_entry_size_in_bytes(max_entry_size_in_bytes_)
    , max_entry_size_in_rows(max_entry_size_in_rows_)
    , min_query_runtime(min_query_runtime_)
    , squash_partial_results(squash_partial_results_)
    , max_block_size(max_block_size_)
    , write_to_memory_cache(write_to_memory_cache_)
    , on_disk_cache(on_disk_cache_)
{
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
    /// The copy is the writer that is finalized when the plan is cloned, so it must run the same consistency check
    /// (`query_cache_use_only_when_data_was_not_changed`) as the original. Without it, `finalizeWrite` of the copy
    /// would store a result that the original writer would have refused.
    , consistency_validator(other.consistency_validator)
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

    /// For `query_cache_use_only_when_data_was_not_changed`: now that the pipeline has finished reading the
    /// source tables, verify they are still in the state encoded in the cache key. If a referenced table
    /// changed during execution, the result does not match the key and must not be stored.
    if (consistency_validator && !consistency_validator())
    {
        LOG_TRACE(logger, "Skipped insert because a referenced table changed during execution, query: {}", doubleQuoteString(key.query_string));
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
void QueryResultCacheReader::buildSourceFromChunks(SharedHeader header, Chunks && chunks, const std::optional<Chunk> & totals, const std::optional<Chunk> & extremes)
{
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
        source_from_chunks_totals = std::make_unique<SourceFromChunks>(header, std::move(chunks_totals));
    }

    if (extremes.has_value())
    {
        Chunks chunks_extremes;
        chunks_extremes.emplace_back(extremes->clone());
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
    size_t on_disk_read_bytes_)
    : source(source_)
    , on_disk_read_bytes(on_disk_read_bytes_)
{
    buildSourceFromChunks(header, std::move(entry.chunks), entry.totals, entry.extremes);

    created_at = created_at_;
    expires_at = expires_at_;
    ignore_quota = ignore_quota_;
    result_column_origins = std::move(result_column_origins_);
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

        buildSourceFromChunks(entry_key.header, std::move(cloned_chunks), entry_mapped->totals, entry_mapped->extremes);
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

        buildSourceFromChunks(entry_key.header, std::move(decompressed_chunks), entry_mapped->totals, entry_mapped->extremes);
    }

    created_at = entry_key.created_at;
    expires_at = entry_key.expires_at;
    ignore_quota = entry_key.ignore_quota;
    result_column_origins = entry_key.result_column_origins;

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

#include <TableFunctions/TableFunctionRemote.h>

#include <Storages/getStructureOfRemoteTable.h>
#include <Storages/StorageDistributed.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Core/Settings.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/typeid_cast.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <array>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_expanded_ast_elements;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


void TableFunctionRemote::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;

    if (args_func.size() != 1)
        throw Exception(help_message, ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);

    ASTs & args = args_func.at(0)->children;

    /// A stored `CREATE TABLE ... AS remote(...)` keeps loading if it was accepted by the per-stage limit
    /// of an older version, as the `Remote` table engine does.
    auto parsed = parseRemoteFunctionArguments(
        args, context, name, is_cluster_function, secure, help_message, /* dependent_table_id = */ nullptr, glob_caller,
        /* limit_total_addresses = */ !arguments_from_stored_definition);
    cluster = std::move(parsed.cluster);
    remote_table_id = std::move(parsed.remote_table_id);
    sharding_key = std::move(parsed.sharding_key);
    remote_table_function_ptr = std::move(parsed.remote_table_function_ptr);
    settings_changes = std::move(parsed.settings_changes);
    definition_arguments = args;

    /// Validate the settings early, so that a misspelled setting is reported during parsing
    /// rather than at the first read from the storage.
    DistributedSettings{}.applyChanges(settings_changes);
}

namespace
{

/// Calls `visit(argument, is_table_function_position)` for each argument of the table function `function`. An argument of
/// a table function may be another table function, also as the value of a named argument (`database = f(...)`).
template <typename Visit>
void forEachArgumentOfTableFunction(const ASTFunction & function, Visit && visit)
{
    if (!function.arguments)
        return;

    for (const auto & argument : function.arguments->children)
    {
        const auto * named_argument = argument->as<ASTFunction>();
        if (named_argument && named_argument->name == "equals" && named_argument->arguments
            && named_argument->arguments->children.size() == 2)
        {
            visit(named_argument->arguments->children[0], /* is_table_function_position = */ false);
            visit(named_argument->arguments->children[1], /* is_table_function_position = */ true);
            continue;
        }
        visit(argument, /* is_table_function_position = */ true);
    }
}

/// Calls `visit(child, is_table_function_position)` for each child of `ast`, which is not a table function. Only a function
/// at a position of a table function is one: in a `FROM` clause or as an argument of a table function. Elsewhere, e.g. in
/// the projection of the query of `view`, a function of the same name is an ordinary function, such as a SQL UDF.
template <typename Visit>
void forEachChild(const IAST & ast, Visit && visit)
{
    const auto * table_expression = ast.as<ASTTableExpression>();
    for (const auto & child : ast.children)
        visit(child, /* is_table_function_position = */ table_expression && child.get() == table_expression->table_function.get());
}

/// The table functions that read the table named by their first arguments: `f(db.table, ...)`, `f(table)` or
/// `f(db, table, ...)`. Other table functions take strings that are not names of tables, e.g. the data of `values`.
bool clusterHasLocalShard(const Cluster & cluster)
{
    return std::ranges::any_of(cluster.getShardsInfo(), [](const auto & shard) { return shard.isLocal(); });
}

bool readsTableNamedByArguments(const String & table_function_name)
{
    static constexpr std::array<std::string_view, 6> names{
        "loop", "mergeTreeIndex", "mergeTreeProjection", "mergeTreeAnalyzeIndexes", "mergeTreeTextIndex", "mergeTreeCodecBlockCounts"};
    return std::ranges::find(names, table_function_name) != names.end();
}

/// The name of a database or of a table that an argument of a table function may be: an identifier or a string literal.
std::optional<String> tryGetNameArgument(const ASTPtr & argument)
{
    if (const auto * identifier = argument->as<ASTIdentifier>(); identifier && identifier->isShort())
        return identifier->name();
    if (const auto * literal = argument->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
        return literal->value.safeGet<String>();
    return {};
}

/// The table that `x IN t` reads: the right operand of an operator of the `IN` family that is an identifier.
std::optional<StorageID> tryGetTableOfInOperator(const ASTFunction & function)
{
    static constexpr std::array<std::string_view, 8> names{
        "in", "notIn", "globalIn", "globalNotIn", "nullIn", "notNullIn", "globalNullIn", "globalNotNullIn"};
    if (std::ranges::find(names, function.name) == names.end() || !function.arguments || function.arguments->children.size() != 2)
        return {};

    /// A table identifier, if the query has been qualified with the current database (see `qualifyTablesOfTarget`).
    if (const auto * table_identifier = function.arguments->children[1]->as<ASTTableIdentifier>())
        return table_identifier->getTableId();

    const auto * identifier = function.arguments->children[1]->as<ASTIdentifier>();
    if (!identifier)
        return {};
    if (identifier->name_parts.size() == 1)
        return StorageID("", identifier->name_parts[0]);
    if (identifier->name_parts.size() == 2)
        return StorageID(identifier->name_parts[0], identifier->name_parts[1]);
    return {};
}


}

void TableFunctionRemote::evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const
{
    /// Parsing the arguments replaces the expressions among them with their values. `checkCanBeUsedToCreateTable` checks
    /// the access to the target that these values name, so the definition has to keep them: otherwise each host of
    /// `ON CLUSTER`, each replica of a `Replicated` database, and each load of the table would evaluate the expressions
    /// again, with nobody to check, and could get another target.
    if (!ast_function.arguments)
        return;

    auto parsed = parseRemoteFunctionArguments(
        ast_function.arguments->children, context, name, is_cluster_function, secure, help_message,
        /* dependent_table_id = */ nullptr, glob_caller);

    /// So do the arguments of a table function that is the target, and of the functions of the `remote` family anywhere
    /// in it: in an argument of another function (`loop`) or in a subquery (`view`). The target is analyzed as the user
    /// by `checkAccessToTargetFunction`, and a nested `remote` evaluates its arguments again each time it is analyzed.
    if (parsed.remote_table_function_ptr)
    {
        evaluateArgumentsOfNestedFunctions(parsed.remote_table_function_ptr, context, /* is_table_function_position = */ true);
        if (clusterHasLocalShard(*parsed.cluster))
            qualifyTablesOfTarget(
                parsed.remote_table_function_ptr, context, /* is_table_function_position = */ true, /* inside_qualified_query = */ false);
    }
}

void TableFunctionRemote::evaluateArgumentsOfRemoteEngine(ASTFunction & engine, bool secure, const ContextPtr & context)
{
    /// The table engine checks the access to its target for these values, as `checkCanBeUsedToCreateTable` does, and
    /// the stored definition has to keep them. The engine replaces its own arguments with their values when it parses
    /// them, but not the arguments of a `remote` in its target (`remote(...)`, `loop(remote(...))`), and the definition
    /// is sent to the hosts of `ON CLUSTER` before the engine parses it.
    if (!engine.arguments || engine.arguments->children.empty())
        return;

    auto parsed = parseRemoteFunctionArguments(
        engine.arguments->children, context, /* name = */ "remote", /* is_cluster_function = */ false, secure,
        getRemoteEngineHelpMessage(secure), /* dependent_table_id = */ nullptr, getRemoteEngineDescriptionCaller(secure));

    if (parsed.remote_table_function_ptr)
    {
        evaluateArgumentsOfNestedFunctions(parsed.remote_table_function_ptr, context, /* is_table_function_position = */ true);
        if (clusterHasLocalShard(*parsed.cluster))
            qualifyTablesOfTarget(
                parsed.remote_table_function_ptr, context, /* is_table_function_position = */ true, /* inside_qualified_query = */ false);
    }
}

void TableFunctionRemote::evaluateArgumentsOfNestedFunctions(const ASTPtr & ast, const ContextPtr & context, bool is_table_function_position)
{
    if (auto * function = ast->as<ASTFunction>(); function && is_table_function_position)
    {
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, context))
        {
            /// The target itself, if it is a function that overrides it, and a nested function of the `remote` family,
            /// which evaluates the functions nested in its own target in its turn.
            table_function->evaluateArgumentsOfTableDefinition(*function, context);
            evaluateNamesOfSourceTable(*function, context);
            if (!typeid_cast<const TableFunctionRemote *>(table_function.get()))
                forEachArgumentOfTableFunction(*function, [&](const ASTPtr & argument, bool is_position)
                {
                    evaluateArgumentsOfNestedFunctions(argument, context, is_position);
                });
            return;
        }
    }

    forEachChild(*ast, [&](const ASTPtr & child, bool is_position) { evaluateArgumentsOfNestedFunctions(child, context, is_position); });
}

void TableFunctionRemote::evaluateNamesOfSourceTable(ASTFunction & function, const ContextPtr & context)
{
    /// `loop` does it itself, and accepts a table function in place of the table.
    if (function.name == "loop" || !readsTableNamedByArguments(function.name) || !function.arguments)
        return;

    auto & args = function.arguments->children;
    if (args.size() < 2)
        return;

    args[0] = evaluateConstantExpressionForDatabaseName(args[0], context);
    args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(args[1], context);
    /// The name of the projection or of the index.
    if ((function.name == "mergeTreeProjection" || function.name == "mergeTreeTextIndex") && args.size() >= 3)
        args[2] = evaluateConstantExpressionOrIdentifierAsLiteral(args[2], context);
}

void TableFunctionRemote::qualifyTablesOfTarget(
    ASTPtr & ast, const ContextPtr & context, bool is_table_function_position, bool inside_qualified_query)
{
    const String current_database = context->getCurrentDatabase();

    if (auto * function = ast->as<ASTFunction>(); function && is_table_function_position)
    {
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, context))
        {
            /// A nested function of the `remote` family qualifies the tables of its own target, if it has a local shard.
            if (typeid_cast<const TableFunctionRemote *>(table_function.get()))
                return;

            if (function->arguments)
            {
                auto & args = function->arguments->children;
                if (function->name == "merge" && args.size() == 1)
                {
                    /// merge('regexp') -> merge('database', 'regexp')
                    args.insert(args.begin(), make_intrusive<ASTLiteral>(current_database));
                }
                else if (function->name == "loop" && args.size() == 1)
                {
                    /// loop(t) -> loop('database', 't')
                    if (const auto * identifier = args[0]->as<ASTIdentifier>(); identifier && identifier->isShort())
                    {
                        String table_name = identifier->name();
                        args[0] = make_intrusive<ASTLiteral>(current_database);
                        args.push_back(make_intrusive<ASTLiteral>(table_name));
                    }
                }

                for (auto & argument : args)
                {
                    if (!inside_qualified_query && (argument->as<ASTSubquery>() || argument->as<ASTSelectWithUnionQuery>()))
                    {
                        /// The query of `view`. A reference to a common table expression is not a table, so the common
                        /// table expressions are expanded first, as for the query of a view (see `InterpreterCreateQuery`).
                        /// A name that a subquery does not see because of `enable_global_with_statement` is a table there.
                        ExpandedASTBudget budget(context->getSettingsRef()[Setting::max_expanded_ast_elements], *argument);
                        ApplyWithSubqueryVisitor::visit(argument, context, budget);
                        AddDefaultDatabaseVisitor visitor(context, current_database);
                        visitor.visit(argument);
                        /// The visitor does not qualify `loop(t)`.
                        qualifyTablesOfTarget(argument, context, /* is_table_function_position = */ false, /* inside_qualified_query = */ true);
                        continue;
                    }

                    /// A table function as an argument, also as the value of a named argument (`database = f(...)`).
                    auto * named_argument = argument->as<ASTFunction>();
                    if (named_argument && named_argument->name == "equals" && named_argument->arguments
                        && named_argument->arguments->children.size() == 2)
                        qualifyTablesOfTarget(
                            named_argument->arguments->children[1], context, /* is_table_function_position = */ true, inside_qualified_query);
                    else
                        qualifyTablesOfTarget(argument, context, /* is_table_function_position = */ true, inside_qualified_query);
                }
            }
            return;
        }
    }

    const auto * table_expression = ast->as<ASTTableExpression>();
    for (auto & child : ast->children)
        qualifyTablesOfTarget(
            child, context, /* is_table_function_position = */ table_expression && child.get() == table_expression->table_function.get(),
            inside_qualified_query);
}

namespace
{

/// Engine arguments are parsed as expressions, which cannot hold a bare select or a nested `SETTINGS`.
bool hasTableFunctionOnlySyntax(const ASTPtr & argument)
{
    const auto * function = argument->as<ASTFunction>();
    if (!function || !function->arguments)
        return false;
    for (const auto & child : function->arguments->children)
        if (child->as<ASTSelectWithUnionQuery>() || child->as<ASTSetQuery>() || hasTableFunctionOnlySyntax(child))
            return true;
    return false;
}

}

ASTPtr TableFunctionRemote::getTableEngineDefinition(bool columns_inferred_from_this_call) const
{
    /// `clusterAllReplicas` has no engine, and `Distributed` is not the same table as `cluster`.
    if (!columns_inferred_from_this_call || is_cluster_function)
        return nullptr;

    /// The engine parses the same arguments; it takes `SETTINGS` after the engine definition.
    ASTs arguments;
    for (const auto & argument : definition_arguments)
    {
        if (argument->as<ASTSetQuery>())
            continue;
        if (hasTableFunctionOnlySyntax(argument))
            return nullptr;
        arguments.push_back(argument->clone());
    }

    auto storage = makeTableEngineDefinition(secure ? "RemoteSecure" : "Remote", std::move(arguments));
    if (!settings_changes.empty())
    {
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        settings->changes = settings_changes;
        storage->set(storage->settings, settings);
    }
    return storage;
}

void TableFunctionRemote::checkCanBeUsedToCreateTable(const ContextPtr & context, bool is_restore_with_known_structure) const
{
    /// `executeImpl` checks the access to the target on a local shard. But for `CREATE TABLE ... AS remote(...)` it is
    /// called with the global context, which is allowed everything, and with `ON CLUSTER` or in a `Replicated` database
    /// it is called by a host that executes the query without the user. So the user who defines the table is checked
    /// here, for what the `Remote` table engine requires of such a user: the table can be used for both reading and
    /// writing, and a query to it can come back to this server with the credentials of the function, not with the
    /// user's (e.g. with `prefer_localhost_replica = 0`).
    if (arguments_from_stored_definition)
        return;

    if (!hasLocalShard())
        return;

    if (remote_table_function_ptr)
    {
        /// With a table function as the target, `remote_table_id` names nothing. The function is analyzed as the user,
        /// also when the columns of the table are given, and executed as the user: see `checkAccessToTargetFunction`.
        try
        {
            getStructureOfRemoteTable(*cluster, remote_table_id, context, remote_table_function_ptr);
            checkAccessToTargetFunction(remote_table_function_ptr, context);
        }
        catch (const Exception & e)
        {
            /// The same concession as the `Remote` table engine makes (see `registerStorageRemote`). What the function
            /// reads may be absent where a table is restored, e.g. the table that `merge` matched has been dropped since
            /// the backup, and a table whose columns are in the backup is restored anyway: a target that cannot be
            /// analyzed cannot be read either. A refusal of the access is never forgiven.
            if (!is_restore_with_known_structure || e.code() == ErrorCodes::ACCESS_DENIED)
                throw;

            LOG_WARNING(
                getLogger("TableFunctionRemote"),
                "Could not analyze the table function that the table function `{}` reads from during RESTORE, "
                "the table is restored with the columns from the backup. Error: {}",
                name, getExceptionMessage(e, /* with_stacktrace= */ true));
        }
        return;
    }

    context->checkAccess(AccessType::SELECT, remote_table_id);
    context->checkAccess(AccessType::INSERT, remote_table_id);

    throwIfRowPolicyFiltersLocalTarget(context);
}

void TableFunctionRemote::throwIfRowPolicyFiltersLocalTarget(const ContextPtr & context) const
{
    /// A query that comes back to this server with the credentials of the function is not filtered by the row policies
    /// of the user. So the grants are not enough when a row policy hides rows of the target from the user.
    if (remote_table_function_ptr || !hasLocalShard())
        return;

    NameSet visited;
    throwIfRowPolicyFiltersTableOrItsSources(remote_table_id, name, context, visited);
}

void TableFunctionRemote::throwIfRowPolicyFiltersTableOrItsSources(
    const StorageID & table, const String & function_name, const ContextPtr & context, NameSet & visited)
{
    const StorageID table_id(table.database_name.empty() ? context->getCurrentDatabase() : table.database_name, table.table_name);
    if (!visited.emplace(table_id.getFullTableName()).second)
        return;

    const auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
    if (!storage)
    {
        /// The table may be absent here, e.g. with `ON CLUSTER`, or the name is not of a table (a `WITH` alias):
        /// the policies of the name are checked.
        auto row_policy_filter = context->getRowPolicyFilter(
            table_id.database_name, table_id.table_name, RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throwRowPolicyFiltersTable(table_id, function_name, context);
        return;
    }

    /// Also the policies of the tables that an `Alias` reads, see `IStorage::getUnderlyingStorages`.
    if (getEffectiveRowPolicyFilter(*storage, table_id, context))
        throwRowPolicyFiltersTable(table_id, function_name, context);

    /// The tables that an `Alias` reads are followed in their turn, e.g. an `Alias` of a view.
    for (const auto & underlying : storage->getUnderlyingStorages())
        if (underlying)
            throwIfRowPolicyFiltersTableOrItsSources(underlying->getStorageID(), function_name, context, visited);

    /// The tables that the table reads are read with the credentials of the function as well.
    const String engine = storage->getName();
    if (engine == "View")
    {
        /// A `DEFINER` view reads with the grants and the policies of its definer, whoever reads it. Another view reads
        /// with those of whoever reads it, which are the credentials of the function.
        const auto metadata = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
        if (metadata->sql_security_type != SQLSecurityType::DEFINER)
            if (const auto & view_query = metadata->getSelectQuery().inner_query)
                throwIfRowPolicyFiltersLocalTablesOf(view_query, function_name, context, /* is_table_function_position = */ false, visited);
    }
    else if (const auto * merge = typeid_cast<const StorageMerge *>(storage.get()))
    {
        throwIfRowPolicyFiltersTablesOfMerge(*merge, function_name, context, visited);
    }
    else if (storage->isView() || engine == "Buffer" || engine == "Distributed")
    {
        /// Which tables these read is not followed here: a materialized view reads its target table, a `Buffer` table
        /// its destination, a `Distributed` table its local shards.
        throwIfRowPolicyRestrictsUser(function_name, context);
    }
}

void TableFunctionRemote::throwIfRowPolicyFiltersTablesOfMerge(
    const StorageMerge & merge, const String & function_name, const ContextPtr & context, NameSet & visited)
{
    for (const auto & iterator : merge.getDatabaseIterators(context))
        for (; iterator->isValid(); iterator->next())
            if (iterator->table())
                throwIfRowPolicyFiltersTableOrItsSources(
                    StorageID(iterator->databaseName(), iterator->name()), function_name, context, visited);
}

void TableFunctionRemote::throwRowPolicyFiltersTable(const StorageID & table_id, const String & function_name, const ContextPtr & context)
{
    /// E.g. `merge` matches the tables whatever the user may see, and the names of the others must not be disclosed.
    if (!context->getAccess()->isGranted(AccessType::SHOW_TABLES, table_id.database_name, table_id.table_name))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Cannot create a table with the table function `{}` because a row policy applies to a table that it reads. "
            "A query to the table can read with the credentials of the function the rows that the policy hides",
            function_name);

    throw Exception(
        ErrorCodes::ACCESS_DENIED,
        "Cannot create a table over {} with the table function `{}` because a row policy applies to it. "
        "A query to the table can read with the credentials of the function the rows that the policy hides",
        table_id.getNameForLogs(), function_name);
}

void TableFunctionRemote::throwIfRowPolicyRestrictsUser(const String & function_name, const ContextPtr & context)
{
    /// Which tables a materialized view, a `Buffer` or a `Distributed` table reads is not followed. If a row policy
    /// restricts some rows of some table for the user, nobody can tell that the target does not read them, so the user
    /// cannot store a target that is read with other credentials. The same is required of `ALTER TABLE ... ATTACH
    /// PARTITION ... FROM` when the hosts do not check the user, see `InterpreterAlterQuery`.
    if (context->hasRestrictingRowPolicyFilter(RowPolicyFilterType::SELECT_FILTER))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Cannot create a table with the table function `{}` over a target on this server that reads a materialized view, "
            "a `Buffer` or a `Distributed` table, because a row policy restricts the rows of some table for the user. A query "
            "to the table can read with the credentials of the function the rows that the policy hides, and which tables "
            "the target reads is not known in advance",
            function_name);
}

bool TableFunctionRemote::hasLocalShard() const
{
    chassert(cluster);
    return clusterHasLocalShard(*cluster);
}

void TableFunctionRemote::checkAccessToTargetFunction(const ASTPtr & target_function, const ContextPtr & context)
{
    /// A query to the table is executed on the local shard as a query to the function, with the credentials of the table.
    /// So the user has to be allowed to read from the function. The structure of the function does not tell that: e.g.
    /// the structure of `loop` or of another `remote` over a table requires only SHOW COLUMNS of the table, while a query
    /// requires SELECT.
    ///
    /// A read of the table checks it for the user who reads: `StorageDistributed::read` analyzes the query to the function
    /// as that user, and this executes the function and what the function is made of, to any depth: a nested `remote`
    /// analyzes the query to its target in its turn. The user who defines the table is checked in the same way,
    /// with a query that reads everything from the function.
    auto select_expression_list = make_intrusive<ASTExpressionList>();
    select_expression_list->children.push_back(make_intrusive<ASTAsterisk>());

    auto select_query = make_intrusive<ASTSelectQuery>();
    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expression_list));
    select_query->addTableFunction(target_function->clone());

    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->list_of_selects = make_intrusive<ASTExpressionList>();
    select_with_union_query->list_of_selects->children.push_back(std::move(select_query));
    select_with_union_query->children.push_back(select_with_union_query->list_of_selects);

    InterpreterSelectQueryAnalyzer::getSampleBlock(select_with_union_query, context, SelectQueryOptions().analyze());

    /// The analysis checks the grants, but not the row policies of the user on the tables that the target reads: a query
    /// to the table can come back to this server with the credentials of the function, which no row policy of the user
    /// filters, and execute the target unfiltered, e.g. `view(SELECT * FROM t)`, `loop(t)`, or a nested `remote` with a
    /// local shard. So such tables are checked as the direct target of the function is.
    NameSet visited;
    throwIfRowPolicyFiltersLocalTablesOf(target_function, "remote", context, /* is_table_function_position = */ true, visited);
}

void TableFunctionRemote::throwIfRowPolicyFiltersLocalTablesOf(
    const ASTPtr & ast, const String & function_name, const ContextPtr & context, bool is_table_function_position, NameSet & visited)
{
    /// The tables are found anywhere in the target: in a `FROM` clause of a subquery (`view`), on the right of `IN`, as the
    /// target of another `remote`, and as an argument of another table function (`loop`), and in what these tables read.
    const auto * function = ast->as<ASTFunction>();
    if (function && is_table_function_position)
    {
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, context))
        {
            if (typeid_cast<const TableFunctionRemote *>(table_function.get()))
            {
                /// What a nested `remote` reads is local only if it has a local shard.
                auto parsed = TableFunctionFactory::instance().get(ast->clone(), context);
                const auto & nested_remote = typeid_cast<const TableFunctionRemote &>(*parsed);
                if (!nested_remote.hasLocalShard())
                    return;
                if (nested_remote.remote_table_function_ptr)
                    throwIfRowPolicyFiltersLocalTablesOf(
                        nested_remote.remote_table_function_ptr, nested_remote.name, context, /* is_table_function_position = */ true,
                        visited);
                else
                    throwIfRowPolicyFiltersTableOrItsSources(nested_remote.remote_table_id, nested_remote.name, context, visited);
                return;
            }

            if (table_function->getName() == "merge")
            {
                /// The tables that match the arguments, which `evaluateArgumentsOfTableDefinition` keeps in the definition.
                const auto merge_ast = ast->clone();
                const auto storage = TableFunctionFactory::instance().get(merge_ast, context)->execute(merge_ast, context, "merge");
                if (const auto * merge = typeid_cast<const StorageMerge *>(storage.get()))
                    throwIfRowPolicyFiltersTablesOfMerge(*merge, function_name, context, visited);
                return;
            }

            if (readsTableNamedByArguments(table_function->getName()) && function->arguments && !function->arguments->children.empty())
            {
                const auto & arguments = function->arguments->children;
                const auto * identifier = arguments[0]->as<ASTIdentifier>();
                if (identifier && identifier->name_parts.size() == 2)
                    throwIfRowPolicyFiltersTableOrItsSources(
                        StorageID(identifier->name_parts[0], identifier->name_parts[1]), function_name, context, visited);
                else if (auto first = tryGetNameArgument(arguments[0]); first && arguments.size() == 1)
                    throwIfRowPolicyFiltersTableOrItsSources(StorageID("", *first), function_name, context, visited);
                else if (auto second = arguments.size() >= 2 ? tryGetNameArgument(arguments[1]) : std::nullopt; first && second)
                    throwIfRowPolicyFiltersTableOrItsSources(StorageID(*first, *second), function_name, context, visited);
            }

            forEachArgumentOfTableFunction(*function, [&](const ASTPtr & argument, bool is_position)
            {
                throwIfRowPolicyFiltersLocalTablesOf(argument, function_name, context, is_position, visited);
            });
            return;
        }
    }

    if (function)
        if (auto table = tryGetTableOfInOperator(*function))
            throwIfRowPolicyFiltersTableOrItsSources(*table, function_name, context, visited);

    if (const auto * table_expression = ast->as<ASTTableExpression>(); table_expression && table_expression->database_and_table_name)
        throwIfRowPolicyFiltersTableOrItsSources(
            table_expression->database_and_table_name->as<ASTTableIdentifier &>().getTableId(), function_name, context, visited);

    forEachChild(*ast, [&](const ASTPtr & child, bool is_position)
    {
        throwIfRowPolicyFiltersLocalTablesOf(child, function_name, context, is_position, visited);
    });
}

StoragePtr TableFunctionRemote::executeImpl(const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// StorageDistributed supports mismatching structure of remote table, so we can use outdated structure for CREATE ... AS remote(...)
    /// without additional conversion in StorageTableFunctionProxy
    if (cached_columns.empty())
        cached_columns = getActualTableStructure(context, is_insert_query);

    chassert(cluster);

    bool has_local_shard = false;
    for (const auto & shard_info : cluster->getShardsInfo())
    {
        if (shard_info.isLocal())
        {
            has_local_shard = true;
            break;
        }
    }

    if (has_local_shard && !is_insert_query)
        context->checkAccess(AccessType::SELECT, remote_table_id);
    else if (has_local_shard)
        context->checkAccess(AccessType::INSERT, remote_table_id);

    DistributedSettings distributed_settings;
    distributed_settings.applyChanges(settings_changes);

    StoragePtr res = std::make_shared<StorageDistributed>(
            StorageID(getDatabaseName(), table_name),
            cached_columns,
            ConstraintsDescription{},
            String{},
            remote_table_id.database_name,
            remote_table_id.table_name,
            String{},
            context,
            sharding_key,
            String{},
            String{},
            distributed_settings,
            LoadingStrictnessLevel::CREATE,
            /* is_fresh_definition = */ true,
            cluster,
            remote_table_function_ptr,
            !is_cluster_function);

    res->startup();
    return res;
}

ColumnsDescription TableFunctionRemote::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    chassert(cluster);
    return getStructureOfRemoteTable(*cluster, remote_table_id, context, remote_table_function_ptr);
}

TableFunctionRemote::TableFunctionRemote(const std::string & name_, bool secure_)
    : name{name_}, secure{secure_}
{
    is_cluster_function = (name == "cluster" || name == "clusterAllReplicas");
    /// `remoteSecure` is registered with the internal name `remote` (the secure flag is the only
    /// difference), but the error about too many generated addresses has to name the table function
    /// the user actually called.
    glob_caller = RemoteDescriptionCaller{
        fmt::format("Table function '{}'", (secure && name == "remote") ? "remoteSecure" : name),
        TABLE_FUNCTION_REMOTE_MAX_ADDRESSES_SETTING,
        /*listing_alternative=*/ {}};
    help_message = PreformattedMessage::create(
        "Table function '{}' requires from {} to {} parameters: "
        "{}",
        name,
        is_cluster_function ? 0 : 1,
        is_cluster_function ? 4 : 6,
        is_cluster_function ? "[<cluster name or default if not specified>, [<database.table> | [<name of remote database>, <name of remote table>] | <table function>]] [, sharding_key]"
                            : "<addresses pattern> [, <name of remote database>, <name of remote table>] [, username[, password], sharding_key]");
}

namespace
{

/// cluster('cluster_name', table_function(...))
SecretArgumentsSpec clusterSecretArguments()
{
    return {.custom = [](FunctionSecretArgumentsFinder & finder) { finder.maskUnknownTableFunction(1); }};
}

}

void registerTableFunctionRemote(TableFunctionFactory & factory)
{
    factory.registerFunction("remote", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("remote"); }, {.description = R"DOCS_MD(
Table function `remote` allows to access remote servers on-the-fly, i.e. without creating a [Distributed](/reference/engines/table-engines/special/distributed) table. Table function `remoteSecure` is same as `remote` but over a secure connection.

Both functions can be used in `SELECT` and `INSERT` queries when the target is an ordinary `db`/`table`. When the target is itself a table function (for example `remote('127.0.0.1', numbers(10))`), the table is read-only: there is no remote table to insert into, so `INSERT` is rejected with a `NOT_IMPLEMENTED` exception.

## Syntax {#syntax}

```sql
remote(addresses_expr, [db, table, user [, password], sharding_key][, SETTINGS name = value, ...])
remote(addresses_expr, [db.table, user [, password], sharding_key][, SETTINGS name = value, ...])
remote(named_collection[, option=value [,..]][, SETTINGS name = value, ...])
remoteSecure(addresses_expr, [db, table, user [, password], sharding_key][, SETTINGS name = value, ...])
remoteSecure(addresses_expr, [db.table, user [, password], sharding_key][, SETTINGS name = value, ...])
remoteSecure(named_collection[, option=value [,..]][, SETTINGS name = value, ...])
```

## Parameters {#parameters}

| Argument       | Description                                                                                                                                                                                                                                                                                                                                                        |
|----------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `addresses_expr` | A remote server address or an expression that generates multiple addresses of remote servers. Format: `host` or `host:port`.<br/><br/>    The `host` can be specified as a server name, or as an IPv4 or IPv6 address. An IPv6 address must be specified in `[]`.<br/><br/>    The `port` is the TCP port on the remote server. If the port is omitted, it uses [tcp_port](/reference/settings/server-settings/settings/tcp-port#tcp_port) from the server config file for table function `remote` (by default, 9000) and [tcp_port_secure](/reference/settings/server-settings/settings/tcp-port#tcp_port_secure) for table function `remoteSecure` (by default, 9440).<br/><br/>    For IPv6 addresses, a port is required.<br/><br/>    If only parameter `addresses_expr` is specified, `db` and `table` will use `system.one` by default.<br/><br/>    Type: [String](/reference/data-types/string). |
| `db`           | Database name. A database name with a dot is given together with the table, as in `` '`my.db`.`table`' ``, because `'my.db'` is read as `db.table`. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                                                             |
| `table`        | Table name. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                                                               |
| `user`         | User name. If not specified, `default` is used. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                         |
| `password`     | User password. If not specified, an empty password is used. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                             |
| `sharding_key` | Sharding key to support distributing data across nodes. For example: `insert into remote('127.0.0.1:9000,127.0.0.2', db, table, 'default', rand())`. Type: [UInt32](/reference/data-types/int-uint).                                                                                                                                                 |
| `SETTINGS name = value, ...` | Settings of the Distributed table created by the function, for example `skip_unavailable_shards`. Optional. A setting specified in the query has priority over it. This clause is accepted only inside the table function; the `Remote` and `RemoteSecure` table engines take the same settings after the engine definition, see [Remote and RemoteSecure engines](/reference/engines/table-engines/special/remote). |

Arguments also can be passed using [named collections](/concepts/features/configuration/server-config/named-collections).

## Returned value {#returned-value}

A table located on a remote server.

## Usage {#usage}

The `remote` and `remoteSecure` table functions are intended for ad hoc queries: they re-establish the connection for each request, re-resolve hostnames every time, and do not count errors when working with various replicas. For a permanent, frequently used set of servers on a self-managed deployment, configure a cluster in the server configuration file and use a [`Distributed`](/reference/engines/table-engines/special/distributed) table instead; always create it ahead of time rather than issuing many `remote` queries. For a persistent remote table without a configured cluster — and in ClickHouse Cloud, where the `Distributed` engine is not available — use the [`Remote` and `RemoteSecure`](/reference/engines/table-engines/special/remote) table engines.

The `remote` table function can be useful in the following cases:

- One-time data migration from one system to another
- Accessing a specific server for data comparison, debugging, and testing, i.e. ad-hoc connections.
- Queries between various ClickHouse clusters for research purposes.
- Infrequent distributed requests that are made manually.
- Distributed requests where the set of servers is re-defined each time.

The same parameters can be used with the `Remote` and `RemoteSecure` table engines to create a persistent table instead of an ad-hoc one, see [Remote and RemoteSecure engines](/reference/engines/table-engines/special/remote). The only difference is the `SETTINGS` clause: the engines take it after the engine definition, `ENGINE = Remote(...) SETTINGS skip_unavailable_shards = 1`, not among the arguments.

### Addresses {#addresses}

```text
example01-01-1
example01-01-1:9440
example01-01-1:9000
localhost
127.0.0.1
[::]:9440
[::]:9000
[2a02:6b8:0:1111::11]:9000
```

Multiple addresses can be comma-separated. In this case, ClickHouse will use distributed processing and send the query to all specified addresses (like shards with different data). Example:

```text
example01-01-1,example01-02-1
```

## Examples {#examples}

### Selecting data from a remote server: {#selecting-data-from-a-remote-server}

```sql
SELECT * FROM remote('127.0.0.1', db.remote_engine_table) LIMIT 3;
```

Or using [named collections](/concepts/features/configuration/server-config/named-collections):

```sql
CREATE NAMED COLLECTION creds AS
        host = '127.0.0.1',
        database = 'db';
SELECT * FROM remote(creds, table='remote_engine_table') LIMIT 3;
```

### Inserting data into a table on a remote server: {#inserting-data-into-a-table-on-a-remote-server}

```sql
CREATE TABLE remote_table (name String, value UInt32) ENGINE=Memory;
INSERT INTO FUNCTION remote('127.0.0.1', currentDatabase(), 'remote_table') VALUES ('test', 42);
SELECT * FROM remote_table;
```

### Migration of tables from one system to another: {#migration-of-tables-from-one-system-to-another}

This example uses one table from a sample dataset.  The database is `imdb`, and the table is `actors`.

#### On the source ClickHouse system (the system that currently hosts the data) {#on-the-source-clickhouse-system-the-system-that-currently-hosts-the-data}

- Verify the source database and table name (`imdb.actors`)

  ```sql
  show databases
  ```

  ```sql
  show tables in imdb
  ```

- Get the CREATE TABLE statement from the source:

```sql
  SELECT create_table_query
  FROM system.tables
  WHERE database = 'imdb' AND table = 'actors'
  ```

  Response

  ```sql
  CREATE TABLE imdb.actors (`id` UInt32,
                            `first_name` String,
                            `last_name` String,
                            `gender` FixedString(1))
                  ENGINE = MergeTree
                  ORDER BY (id, first_name, last_name, gender);
  ```

#### On the destination ClickHouse system {#on-the-destination-clickhouse-system}

- Create the destination database:

  ```sql
  CREATE DATABASE imdb
  ```

- Using the CREATE TABLE statement from the source, create the destination:

  ```sql
  CREATE TABLE imdb.actors (`id` UInt32,
                            `first_name` String,
                            `last_name` String,
                            `gender` FixedString(1))
                  ENGINE = MergeTree
                  ORDER BY (id, first_name, last_name, gender);
  ```

#### Back on the source deployment {#back-on-the-source-deployment}

Insert into the new database and table created on the remote system.  You will need the host, port, username, password, destination database, and destination table.

```sql
INSERT INTO FUNCTION
remoteSecure('remote.clickhouse.cloud:9440', 'imdb.actors', 'USER', 'PASSWORD')
SELECT * from imdb.actors
```

## Globbing {#globs-in-addresses}

Patterns in `{ }` are used to generate a set of shards and to specify replicas. If there are multiple pairs of `{ }`, then the direct product of the corresponding sets is generated.

The following pattern types are supported.

- `{a,b,c}` - Represents any of alternative strings `a`, `b` or `c`. The pattern is replaced with `a` in the first shard address and replaced with `b` in the second shard address and so on. For instance, `example0{1,2}-1` generates addresses `example01-1` and `example02-1`.
- `{N..M}` - A range of numbers. This pattern generates shard addresses with incrementing indices from `N` to (and including) `M`. For instance, `example0{1..2}-1` generates `example01-1` and `example02-1`.
- `{0n..0m}` - A range of numbers with leading zeroes. This pattern preserves leading zeroes in indices. For instance, `example{01..03}-1` generates `example01-1`, `example02-1` and `example03-1`.
- `{a|b}` - Any number of variants separated by a `|`. The pattern specifies replicas. For instance, `example01-{1|2}` generates replicas `example01-1` and `example01-2`.

The query will be sent to the first healthy replica. However, for `remote` the replicas are iterated in the order currently set in the [load_balancing](/reference/settings/session-settings/load-balancing#load_balancing) setting.
The number of generated addresses is limited by [table_function_remote_max_addresses](/reference/settings/session-settings/table#table_function_remote_max_addresses) setting.
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, remoteSecretArguments(),
        {.named_collection_argument = 0, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("remoteSecure", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("remote", /* secure = */ true); }, {.description = R"DOC(Like the remote table function, but establishes a TLS-encrypted (secure) connection to the remote server.)DOC", .category = FunctionDocumentation::Category::TableFunction}, remoteSecretArguments(),
        {.named_collection_argument = 0, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("cluster", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("cluster"); }, {.description = R"DOCS_MD(
Allows accessing all shards (configured in the `remote_servers` section) of a cluster without creating a [Distributed](/reference/engines/table-engines/special/distributed) table. Only one replica of each shard is queried.

`clusterAllReplicas` function — same as `cluster`, but all replicas are queried. Each replica in a cluster is used as a separate shard/connection.

<Note>
All available clusters are listed in the [system.clusters](/reference/system-tables/clusters) table.
</Note>

## Syntax {#syntax}

```sql
cluster(['cluster_name', db.table, sharding_key][, SETTINGS name = value, ...])
cluster(['cluster_name', db, table, sharding_key][, SETTINGS name = value, ...])
clusterAllReplicas(['cluster_name', db.table, sharding_key][, SETTINGS name = value, ...])
clusterAllReplicas(['cluster_name', db, table, sharding_key][, SETTINGS name = value, ...])
```
## Arguments {#arguments}

| Arguments                   | Type                                                                                                                                              |
|-----------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|
| `cluster_name`              | Name of a cluster that is used to build a set of addresses and connection parameters to remote and local servers, set `default` if not specified. |
| `db.table` or `db`, `table` | Name of a database and a table.                                                                                                                   |
| `sharding_key`              | A sharding key. Optional. Needs to be specified if the cluster has more than one shard.                                                           |
| `SETTINGS name = value, ...` | Settings of the Distributed table created by the function, for example `skip_unavailable_shards`. Optional. A setting specified in the query has priority over it. |

## Returned value {#returned-value}

The dataset from clusters.

## Using macros {#using-macros}

`cluster_name` can contain macros — substitution in `{}`. The substituted value is taken from the [macros](/reference/settings/server-settings/settings/other#macros) section of the server configuration file.

Example:

```sql
SELECT * FROM cluster('{cluster}', default.example_table);
```

## Usage and recommendations {#usage_recommendations}

Using the `cluster` and `clusterAllReplicas` table functions are less efficient than creating a `Distributed` table because in this case, the server connection is re-established for every request. When processing a large number of queries, please always create the `Distributed` table ahead of time, and do not use the `cluster` and `clusterAllReplicas` table functions.

The `cluster` and `clusterAllReplicas` table functions can be useful in the following cases:

- Accessing a specific cluster for data comparison, debugging, and testing.
- Queries to various ClickHouse clusters and replicas for research purposes.
- Infrequent distributed requests that are made manually.

Connection settings like `host`, `port`, `user`, `password`, `compression`, `secure` are taken from `<remote_servers>` config section. See details in [Distributed engine](/reference/engines/table-engines/special/distributed).

## Related {#related}

- [skip_unavailable_shards](/reference/settings/session-settings/skip-unavailable-shards#skip_unavailable_shards)
- [load_balancing](/reference/settings/session-settings/load-balancing#load_balancing)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, clusterSecretArguments(),
        {.allow_readonly = true, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("clusterAllReplicas", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("clusterAllReplicas"); }, {.description = R"DOC(Like the cluster table function, but queries all replicas of every shard in the cluster instead of a single replica per shard.)DOC", .category = FunctionDocumentation::Category::TableFunction}, clusterSecretArguments(),
        {.allow_readonly = true, .is_expression_argument_fn = isRemoteExpressionArgument}});
}

}

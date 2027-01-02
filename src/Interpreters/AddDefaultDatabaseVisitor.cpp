#include <Interpreters/AddDefaultDatabaseVisitor.h>

#include <Interpreters/tryGetTableNameFromIdentifierOrLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Poco/String.h>


namespace DB
{

namespace
{

/// The aliases are registered in `FunctionFactory` as case-insensitive.
bool isCurrentDatabaseFunction(const ASTFunction & function)
{
    if (function.arguments && !function.arguments->children.empty())
        return false;

    if (function.name == "currentDatabase")
        return true;

    const String lowered_name = Poco::toLower(function.name);
    return lowered_name == "database" || lowered_name == "schema" || lowered_name == "current_database";
}

/// Replaces `currentDatabase()`, also written `DATABASE()`, `SCHEMA()` or `current_database()`, with the literal `database_name`
/// in `ast` and everywhere below it. `parent`, if given, is the node holding `ast`: the pointer it may keep to the old node
/// besides `children` is updated too. Without `parent` the node holding `ast` must keep no other pointer to it:
/// an element of an `ASTExpressionList` or a root is fine, the `WHERE` of an `ASTSelectQuery` is not.
void replaceCurrentDatabaseFunctionWithLiteral(ASTPtr & ast, const String & database_name, IAST * parent = nullptr)
{
    if (const auto * function = ast->as<ASTFunction>(); function && isCurrentDatabaseFunction(*function))
    {
        ASTPtr old_ast = ast;
        ast = make_intrusive<ASTLiteral>(database_name);
        if (parent)
            parent->updatePointerToChild(old_ast.get(), ast);
        return;
    }

    for (auto & child : ast->children)
        replaceCurrentDatabaseFunctionWithLiteral(child, database_name, /* parent = */ ast.get());
}

/// Adds `database_name` to a function which names no database:
///     merge('regexp'), merge('', 'regexp')  ->  merge('database_name', 'regexp')
///     merge(currentDatabase(), 'regexp')    ->  merge('database_name', 'regexp')
void qualifyDatabaseNameInArgument(ASTs & args, size_t start_arg_index, size_t num_database_name_args, const String & database_name)
{
    if ((num_database_name_args > 1) || (start_arg_index + num_database_name_args > args.size()))
        return;

    if (num_database_name_args == 0)
    {
        args.insert(args.begin() + start_arg_index, make_intrusive<ASTLiteral>(database_name));
        return;
    }

    auto & database_arg = args[start_arg_index];

    /// `currentDatabase()` would be evaluated too late, under another current database.
    /// The argument can be an expression, e.g. concat(currentDatabase(), ''), so it is replaced everywhere in the argument.
    replaceCurrentDatabaseFunctionWithLiteral(database_arg, database_name);

    /// An empty name means the current database.
    if (const auto * literal = database_arg->as<ASTLiteral>();
        literal && (literal->value.getType() == Field::Types::String) && literal->value.safeGet<String>().empty())
        database_arg = make_intrusive<ASTLiteral>(database_name);
}

/// Adds the database to the table of a function as a separate argument, `database_name` if the function names no database:
///     timeSeriesTags(table)                     ->  timeSeriesTags('database_name', table)
///     timeSeriesTags('table')                   ->  timeSeriesTags('database_name', 'table')
///     timeSeriesTags('db.table')                ->  timeSeriesTags('db', 'table')
///     timeSeriesTags(currentDatabase(), table)  ->  timeSeriesTags('database_name', table)
/// `db.table` is left as written, and so is a table in `temporary_table_names`: a temporary table is found by the bare name.
void qualifyTableNameInTwoArguments(
    ASTs & args,
    size_t start_arg_index,
    size_t num_table_name_args,
    const String & database_name,
    const std::set<String> & temporary_table_names)
{
    if (((num_table_name_args != 1) && (num_table_name_args != 2)) || (start_arg_index + num_table_name_args > args.size()))
        return;

    if (num_table_name_args == 2)
    {
        qualifyDatabaseNameInArgument(args, start_arg_index, /* num_database_name_args = */ 1, database_name);
        return;
    }

    auto & table_arg = args[start_arg_index];
    auto table_name = tryGetTableNameFromIdentifierOrLiteral(table_arg);
    if (!table_name)
        return;

    const bool has_database = !table_name->database.empty();

    /// `db.table` is left as written.
    if (has_database && table_arg->as<ASTIdentifier>())
        return;

    /// A temporary table is found by the bare name.
    if (!has_database && temporary_table_names.contains(table_name->table))
        return;

    /// The database written in a string is moved to the new argument.
    args.insert(args.begin() + start_arg_index, make_intrusive<ASTLiteral>(has_database ? table_name->database : database_name));
    if (has_database)
        args[start_arg_index + 1] = make_intrusive<ASTLiteral>(table_name->table);
}

}

void AddDefaultDatabaseVisitor::visitTableFunction(IAST & table_function) const
{
    if (database_name.empty())
        return;

    auto * function = table_function.as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    auto & arguments = function->arguments->children;

    const auto & function_name = function->name;

    if (function_name == "merge")
    {
        /// The arguments are `tables_regexp` or `database, tables_regexp`.
        qualifyDatabaseNameInArgument(
            arguments, /* start_arg_index = */ 0, /* num_database_name_args = */ arguments.size() - 1, database_name);
    }
    else if (function_name == "timeSeriesSelector")
    {
        /// The positional arguments are `[database, ] table, selector`; the named arguments follow them.
        /// The syntax before 27.1, to be removed in 27.2, has no named arguments:
        /// `min_time, max_time, return_columns` are positional and follow `selector`.
        const size_t num_positional_args = getNumPositionalArgs(arguments);
        const bool is_previous_syntax
            = (num_positional_args == arguments.size()) && ((num_positional_args == 5) || (num_positional_args == 6));
        const size_t num_table_name_args = num_positional_args - 1 - (is_previous_syntax ? 3 : 0);
        qualifyTableNameInTwoArguments(arguments, /* start_arg_index = */ 0, num_table_name_args, database_name, external_tables);
    }
    else if (function_name == "prometheusQuery" || function_name == "prometheusQueryRange")
    {
        /// The positional arguments are `[database, ] table, query`; the named arguments follow them.
        /// A call always names its time, so a call without named arguments is in the syntax before 27.1, to be removed in 27.2:
        /// `time` or `start_time, end_time, step` are positional and follow `query`.
        const size_t num_positional_args = getNumPositionalArgs(arguments);
        const bool is_previous_syntax = (num_positional_args == arguments.size());
        const size_t num_positional_time_args = is_previous_syntax ? ((num_positional_args <= 4) ? 1 : 3) : 0;
        const size_t num_table_name_args = num_positional_args - 1 - num_positional_time_args;
        qualifyTableNameInTwoArguments(arguments, /* start_arg_index = */ 0, num_table_name_args, database_name, external_tables);
    }
    else if (function_name == "timeSeriesFindMetricFamilies" || function_name == "timeSeriesSamples" || function_name == "timeSeriesData"
        || function_name == "timeSeriesTags" || function_name == "timeSeriesTimeRanges" || function_name == "timeSeriesMetricFamilies"
        || function_name == "timeSeriesMetrics")
    {
        /// The positional arguments are `[database, ] table`; the named argument of `timeSeriesFindMetricFamilies` follows them.
        qualifyTableNameInTwoArguments(
            arguments, /* start_arg_index = */ 0, /* num_table_name_args = */ getNumPositionalArgs(arguments), database_name, external_tables);
    }

    /// A table function can be an argument of another table function, e.g. `remote('127.0.0.1', merge('tables_regexp'))`.
    for (auto & argument : arguments)
        visitTableFunction(*argument);
}

}

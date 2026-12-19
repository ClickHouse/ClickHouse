#include <iomanip>

#include <Poco/String.h>

#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTFormatting.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Common/quoteString.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <IO/CompressionMethod.h>

#include <Common/StringUtils.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int BAD_ARGUMENTS;
}

String ASTInsertQuery::getDatabase() const
{
    String name;
    tryGetIdentifierNameInto(database, name);
    return name;
}

String ASTInsertQuery::getTable() const
{
    String name;
    tryGetIdentifierNameInto(table, name);
    return name;
}

void ASTInsertQuery::setDatabase(const String & name)
{
    reset(database);
    if (!name.empty())
        set(database, make_intrusive<ASTIdentifier>(name));
}

void ASTInsertQuery::setTable(const String & name)
{
    reset(table);
    if (!name.empty())
        set(table, make_intrusive<ASTIdentifier>(name));
}

void ASTInsertQuery::writeJSON(WriteBuffer & out) const
{
    /// Inline data (`INSERT INTO t VALUES (1)`, `INSERT ... FORMAT ... <payload>`) is represented as a
    /// non-owning `data`..`end` view into the original query buffer and/or an external streaming `tail`
    /// `ReadBuffer`. None of it is reproduced by `formatImpl` (which only prints `FORMAT <format>`/`VALUES`),
    /// and `tail` cannot be serialized at all. Rather than emit lossy JSON, reject such queries.
    if (data || tail)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "INSERT with inline data is not supported by parseQueryToJSON during AST JSON deserialization");

    JSONObjectWriter w(out, "InsertQuery");

    if (!table_id.database_name.empty())
        w.writeString("database_name", table_id.database_name);
    if (!table_id.table_name.empty())
        w.writeString("table_name", table_id.table_name);

    w.writeChild("database", database);
    w.writeChild("table", table);

    if (!format.empty())
        w.writeString("format", format);

    if (async_insert_flush)
        w.writeBool("async_insert_flush", true);

    w.writeChild("columns", columns);
    w.writeChild("table_function", table_function);
    w.writeChild("partition_by", partition_by);
    w.writeChild("settings_ast", settings_ast);
    w.writeChild("select", select);
    w.writeChild("returning", returning);
    w.writeChild("infile", infile);
    w.writeChild("compression", compression);
}

void ASTInsertQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    table_id.database_name = r.getString("database_name");
    table_id.table_name = r.getString("table_name");

    /// `database`/`table` are parser-produced identifiers; `getDatabase`/`getTable` read them via
    /// `tryGetIdentifierNameInto`, so reject other node types here.
    auto db_child = r.readIdentifierChild("database");
    if (db_child)
    {
        database = db_child;
        children.push_back(database);
    }

    auto tbl_child = r.readIdentifierChild("table");
    if (tbl_child)
    {
        table = tbl_child;
        children.push_back(table);
    }

    format = r.getString("format");
    async_insert_flush = r.getBool("async_insert_flush");

    /// `columns` is parser-produced as an `ASTExpressionList` (the INSERT column list).
    /// `formatImpl` prints it and `processColumnTransformers` iterates `columns->children`,
    /// so a non-`ASTExpressionList` from malformed `clickhouse_json` (e.g. a bare identifier)
    /// would format as a column list while exposing an empty child list to execution. Reject it.
    auto child = r.readChildOfType<ASTExpressionList>("columns");
    if (child)
    {
        columns = child;
        children.push_back(columns);
    }

    /// `table_function` is parser-owned as an `ASTFunction` (`INSERT INTO FUNCTION ...`).
    /// `ClientBase::setInsertionTable` and `formatImpl` downcast it with `as<ASTFunction>()`,
    /// so a non-`ASTFunction` from malformed `clickhouse_json` must be rejected here.
    child = r.readScreenedChildOfType<ASTFunction>("table_function");
    if (child)
    {
        child->as<ASTFunction &>().setKind(ASTFunction::Kind::TABLE_FUNCTION);
        table_function = child;
        children.push_back(table_function);
    }

    child = r.readExpressionChild("partition_by");
    if (child)
    {
        partition_by = child;
        children.push_back(partition_by);
    }

    /// Query-local `SETTINGS` clauses are parsed as `ASTSetQuery`. `InterpreterSetQuery`,
    /// `InsertQuerySettingsPushDownVisitor`, and `DDLTask` downcast `settings_ast` with
    /// `as<ASTSetQuery>()`, so a non-`ASTSetQuery` from malformed `clickhouse_json` must be
    /// rejected here instead of reaching those downcasts.
    child = r.readChildOfType<ASTSetQuery>("settings_ast");
    if (child)
    {
        settings_ast = child;
        children.push_back(settings_ast);
    }

    /// `select` is parser-produced as an `ASTSelectWithUnionQuery` (`INSERT ... SELECT`). Insert
    /// execution downcasts it (`applyTrivialInsertSelectOptimization`, the distributed-insert paths),
    /// so reject any other node type from malformed `clickhouse_json` here.
    child = r.readScreenedChildOfType<ASTSelectWithUnionQuery>("select");
    if (child)
    {
        select = child;
        children.push_back(select);
    }

    child = r.readScreenedChildOfType<ASTSelectWithUnionQuery>("returning");
    if (child)
    {
        returning = child;
        children.push_back(returning);
    }

    /// `FROM INFILE`/`COMPRESSION` are both string `ASTLiteral`s in the SQL grammar, and
    /// `COMPRESSION` is only valid when `INFILE`, a bare `FORMAT` or `input` is present. `formatImpl`, `ClientBase`,
    /// `AsynchronousInsertQueue` and `getReadBufferFromASTInsertQuery` later downcast these
    /// with `as<ASTLiteral &>()` and read them as strings, so a wrong node type or a
    /// non-string literal from malformed `clickhouse_json` must be rejected at the boundary.
    child = r.readChildOfType<ASTLiteral>("infile");
    if (child)
    {
        if (child->as<ASTLiteral &>().value.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'infile' must be a string literal during AST JSON deserialization");
        infile = child;
        children.push_back(infile);
    }

    child = r.readChildOfType<ASTLiteral>("compression");
    if (child)
    {
        /// Mirrors `ParserInsertQuery`: `compression` needs a data stream (`infile`, a bare `format`, or
        /// `input`). `input` carries a stream even when its format comes from `settings` rather than a
        /// `format` field, so do not require `format` there.
        bool has_data_stream = infile
            || (select && selectReadsInlineDataViaInputFunction(select))
            || (!select && !format.empty());
        if (!has_data_stream)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'compression' is only valid together with 'infile', a bare 'format' (no 'select'), "
                "or a 'select' that reads via input() during AST JSON deserialization");
        if (child->as<ASTLiteral &>().value.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'compression' must be a string literal during AST JSON deserialization");
        compression = child;
        children.push_back(compression);
    }

    /// `partition_by` is parser-produced only in the `INSERT INTO FUNCTION` branch
    /// (`ParserInsertQuery`); `formatImpl` hides it for ordinary inserts, but
    /// `InterpreterInsertQuery::execute` still applies it, so an ordinary insert carrying a hidden
    /// `partition_by` would execute against a clause the formatted SQL cannot show. Reject it.
    if (partition_by && !table_function)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'partition_by' is only valid for INSERT INTO FUNCTION (requires 'table_function') during AST JSON deserialization");

    /// The parser produces exactly one destination form: `INSERT INTO FUNCTION f(...)` (table_function)
    /// or `INSERT INTO [db.]t` (the `database`/`table` identifiers; `table_id` is the normalized
    /// equivalent populated later). `formatImpl` picks one by precedence (function > table_id >
    /// database/table) while `getTable`/`getDatabase` and insertion context may read a different one,
    /// so multiple forms would let the displayed target diverge from the executed one. Require exactly one.
    const size_t destinations = (table_function ? 1 : 0)
        + (table_id.empty() ? 0 : 1)
        + ((database || table) ? 1 : 0);
    if (destinations != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`InsertQuery` must specify exactly one destination form ('table_function', 'table_id', or 'database'/'table') during AST JSON deserialization");

    /// In the `database`/`table` form, `formatImpl` requires a table (`chassert(table)`); a bare
    /// `database` without a `table` is not a valid target.
    if (database && !table)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`InsertQuery` 'database' requires a 'table' during AST JSON deserialization");
}

void ASTInsertQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << "INSERT INTO" << " ";
    if (table_function)
    {
        ostr << "FUNCTION" << " ";
        table_function->format(ostr, settings, state, frame);
        if (partition_by)
        {
            ostr << " " << "PARTITION BY" << " ";
            partition_by->format(ostr, settings, state, frame);
        }
    }
    else if (table_id)
    {
        /// A leading `function` must stay quoted, otherwise it parses as INSERT INTO FUNCTION.
        auto quote_first = [](const String & name) { return Poco::toUpper(name) == "FUNCTION" ? backQuote(name) : backQuoteIfNeed(name); };
        if (!table_id.database_name.empty())
            ostr << quote_first(table_id.database_name) << "." << backQuoteIfNeed(table_id.table_name);
        else
            ostr << quote_first(table_id.table_name);
    }
    else
    {
        chassert(table);
        const auto & first = database ? database : table;
        String first_name;
        if (tryGetIdentifierNameInto(first, first_name) && Poco::toUpper(first_name) == "FUNCTION")
            settings.writeIdentifier(ostr, first_name, /*ambiguous=*/true);
        else
            first->format(ostr, settings, state, frame);

        if (database)
        {
            ostr << '.';
            table->format(ostr, settings, state, frame);
        }
    }

    if (columns)
    {
        ostr << " ";
        formatASTListInParentheses(*columns, ostr, settings, state, frame);
    }

    if (returning)
    {
        ostr << " RETURNING (";
        returning->format(ostr, settings, state, frame);
        ostr << ")";
    }

    if (infile)
    {
        ostr
            << " "
            << "FROM INFILE"

            << " " << quoteString(infile->as<ASTLiteral &>().value.safeGet<std::string>());
        if (compression)
            ostr
                << " "
                << "COMPRESSION"

                << " " << quoteString(compression->as<ASTLiteral &>().value.safeGet<std::string>());
    }

    if (settings_ast)
    {
        ostr << settings.nl_or_ws << "SETTINGS" << " ";
        settings_ast->format(ostr, settings, state, frame);
    }

    /// Compatibility for INSERT without SETTINGS to format in oneline, i.e.:
    ///
    ///     INSERT INTO foo VALUES
    ///
    /// But
    ///
    ///     INSERT INTO foo
    ///     SETTINGS max_threads=1
    ///     VALUES
    ///
    char delim = settings_ast ? settings.nl_or_ws : ' ';

    /// Inline-data `COMPRESSION` is parsed before the `VALUES`/`FORMAT`/`SELECT` clause, so print it before
    /// that too (`FROM INFILE` prints its own `COMPRESSION` right after the file name, above).
    if (!infile && compression)
    {
        ostr << delim
            << "COMPRESSION" << " " << quoteString(compression->as<ASTLiteral &>().value.safeGet<std::string>());
        delim = ' ';
    }

    if (select)
    {
        ostr << delim;
        /// Disable FROM-first syntax to avoid parsing ambiguity with INSERT ... FROM INFILE.
        /// Only affects the immediate SELECT, not nested subqueries.
        bool was_disable_from_first_syntax = frame.disable_from_first_syntax;
        frame.disable_from_first_syntax = true;
        select->format(ostr, settings, state, frame);
        frame.disable_from_first_syntax = was_disable_from_first_syntax;

        /// For INSERT ... SELECT ... FROM input('...') FORMAT Values,
        /// the FORMAT clause must be preserved in the formatted output.
        /// The parser reads the format name as one identifier and accepts any bare word, also a keyword (`Null`, `Values`).
        if (!format.empty())
        {
            ostr << delim
                << "FORMAT" << " " << backQuoteIfNotBareWord(format);
        }
    }
    else
    {
        if (!format.empty())
        {
            ostr << delim
                << "FORMAT" << " " << backQuoteIfNotBareWord(format);
        }
        else if (!infile)
        {
            ostr << delim
                << "VALUES";
        }
    }
}

void ASTInsertQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(table_id.database_name);
    hash_state.update(table_id.table_name);
    hash_state.update(table_id.uuid);
    hash_state.update(format);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}


namespace
{

void tryFindInputTableFunction(const ASTPtr & ast, ASTPtr & input_function)
{
    checkStackSize();

    const auto * function = ast->as<ASTFunction>();
    if (!function)
        return;

    if (function->name == "input")
    {
        if (input_function)
            throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "You can use the `input` function only once in a query.");
        input_function = ast;
    }
    else if (function->arguments)
    {
        /// Nested table functions have no `ASTTableExpression`, but scalar arguments must not be treated as table functions.
        const auto & arguments = function->arguments->children;
        if (function->name == "loop" && arguments.size() == 1)
            tryFindInputTableFunction(arguments[0], input_function);
        else if (function->name == "viewIfPermitted" && arguments.size() == 2)
            tryFindInputTableFunction(arguments[1], input_function);
        else if (function->name == "remote" || function->name == "remoteSecure"
            || function->name == "cluster" || function->name == "clusterAllReplicas")
        {
            if (arguments.size() > 1)
                tryFindInputTableFunction(arguments[1], input_function);
            for (size_t i = 1; i < arguments.size(); ++i)
            {
                const auto * argument = arguments[i]->as<ASTFunction>();
                if (!argument || argument->name != "equals" || !argument->arguments || argument->arguments->children.size() != 2)
                    continue;
                const auto & key_value = argument->arguments->children;
                const auto * key = key_value[0]->as<ASTIdentifier>();
                if (key && (key->name() == "database" || key->name() == "db"))
                    tryFindInputTableFunction(key_value[1], input_function);
            }
        }
    }
}

}

void ASTInsertQuery::tryFindInputFunction(const ASTPtr & ast, ASTPtr & input_function)
{
    checkStackSize();

    if (!ast)
        return;
    for (const auto & child : ast->children)
        tryFindInputFunction(child, input_function);

    if (const auto * table_expression = ast->as<ASTTableExpression>(); table_expression && table_expression->table_function)
        tryFindInputTableFunction(table_expression->table_function, input_function);
}


void ASTInsertQuery::tryFindInputFunction(ASTPtr & input_function) const
{
    tryFindInputFunction(select, input_function);
}

CompressionMethod ASTInsertQuery::resolveCompressionMethod(CompressionMethod auto_fallback) const
{
    if (!compression)
        return CompressionMethod::None;

    const auto & compression_method_node = compression->as<ASTLiteral &>();
    String compression_method_string = compression_method_node.value.safeGet<std::string>();
    /// `chooseCompressionMethod` matches every hint case-insensitively; do the same for 'auto' so
    /// `COMPRESSION 'AUTO'` uses `auto_fallback` instead of silently resolving to `None`.
    /// An empty method means "detect it", as for `FROM INFILE`, so it is the same as 'auto'.
    toLowerASCII(compression_method_string);
    if (compression_method_string == "auto" || compression_method_string.empty())
        return auto_fallback;
    return chooseCompressionMethod("", compression_method_string);
}

bool ASTInsertQuery::isCompressionEffective() const
{
    return resolveCompressionMethod(CompressionMethod::None) != CompressionMethod::None;
}

bool selectReadsInlineDataViaInputFunction(const ASTPtr & select)
{
    ASTPtr input_function;
    ASTInsertQuery::tryFindInputFunction(select, input_function);
    return input_function != nullptr;
}

}

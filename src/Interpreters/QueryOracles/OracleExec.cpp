#include <Interpreters/QueryOracles/OracleExec.h>
#include <Interpreters/QueryOracles/OracleSettings.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/Context.h>
#include <Interpreters/IInterpreter.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/Access/ASTDropAccessEntityQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <QueryPipeline/BlockIO.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Core/Block.h>
#include <Columns/IColumn.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
extern const int TOO_MANY_ROWS;
extern const int TOO_MANY_BYTES;
}

namespace
{

thread_local const OracleReadObserver * current_read_observer = nullptr;

void notifyReadObserver(const std::string & sql, const ContextPtr & context)
{
    if (current_read_observer)
        (*current_read_observer)(sql, context);
}

/// Split TabSeparated output into rows. ClickHouse always terminates a TSV row with `\n`, so the
/// canonical form is `<row1>\n...\n<rowN>\n`. Strip exactly one trailing `\n` if present (it
/// terminates the last row, not a separator), then split on `\n`. This produces the right number
/// of rows even when many are empty strings (e.g. unmatched LEFT JOIN rows for a String column).
Rows splitIntoRows(const std::string & output)
{
    Rows rows;
    if (output.empty())
        return rows;

    std::string_view sv{output};
    if (sv.back() == '\n')
        sv.remove_suffix(1);

    size_t start = 0;
    while (true)
    {
        size_t end = sv.find('\n', start);
        if (end == std::string_view::npos)
        {
            rows.emplace_back(sv.substr(start));
            break;
        }
        rows.emplace_back(sv.substr(start, end - start));
        start = end + 1;
    }

    return rows;
}

void shapeRows(Rows & rows, ResultShape shape)
{
    if (shape == ResultShape::Ordered)
        return;
    std::sort(rows.begin(), rows.end());
    if (shape == ResultShape::SortedSet)
        rows.erase(std::unique(rows.begin(), rows.end()), rows.end());
}

/// A sub-query runs on a thread group of its own context: code that takes the query context from the thread
/// (e.g. distributed plan stage tasks) must see the oracle's settings, not the fuzzed query's.
ThreadGroupSwitcher switchToThreadGroupOf(const ContextPtr & oracle_context)
{
    return ThreadGroupSwitcher(ThreadGroup::createForQuery(oracle_context), ThreadName::AST_FUZZER, /*allow_existing_group=*/ true);
}

}

namespace
{

std::string structuralName(const DataTypePtr & type)
{
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return "Nullable(" + structuralName(nullable->getNestedType()) + ")";
    if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return "LowCardinality(" + structuralName(low_cardinality->getDictionaryType()) + ")";
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return "Array(" + structuralName(array->getNestedType()) + ")";
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return "Map(" + structuralName(map->getKeyType()) + ", " + structuralName(map->getValueType()) + ")";
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        std::string name = "Tuple(";
        for (size_t i = 0; i < tuple->getElements().size(); ++i)
            name += (i ? ", " : "") + structuralName(tuple->getElements()[i]);
        return name + ")";
    }
    return type->getName();
}

}

std::string OracleExec::structuralTypeName(const std::string & type_name)
{
    try
    {
        return structuralName(DataTypeFactory::instance().get(type_name));
    }
    catch (...)
    {
        /// Ok: the name as it is.
        return type_name;
    }
}

ScopedOracleReadObserver::ScopedOracleReadObserver(OracleReadObserver observer_)
    : observer(std::move(observer_)), previous(current_read_observer)
{
    current_read_observer = &observer;
}

ScopedOracleReadObserver::~ScopedOracleReadObserver()
{
    current_read_observer = previous;
}

ContextMutablePtr OracleExec::makeOracleContext(const ContextMutablePtr & base_context)
{
    auto session_context = Context::createCopy(base_context);
    session_context->makeSessionContext();

    auto oracle_context = Context::createCopy(session_context);
    oracle_context->makeQueryContext();

    /// Apply every neutralization from the single source of truth (QueryOracles/OracleSettings).
    /// This is the ONLY place these pins are applied; `isPinnedByOracleContext` mirrors the same
    /// list so the setting-flip sweep can never flip a pinned setting. Rationale for each pin
    /// lives in the `why` field there (single-thread pin closes a pipeline-teardown UAF; the
    /// read/result caps throw rather than truncate; `readonly`/`implicit_transaction` off keep
    /// fixture DDL executable).
    for (const auto & pin : oraclePinnedSettings())
        oracle_context->setSetting(pin.name, pin.value);
    /// Not a setting, so not a pin: the filters an HTTP request adds (`?filter=`, the URL path) are kept on the
    /// context, and `applyQueryConstructionSettings` would add them to every oracle query as a `WHERE`.
    oracle_context->setHTTPCombinedFilter("");

    oracle_context->setCurrentQueryId("");
    return oracle_context;
}

std::optional<Rows> OracleExec::executeRows(
    const std::string & sql, const ContextMutablePtr & base_context,
    ResultShape shape, const SettingsOverlay & overlay)
{
    auto oracle_context = makeOracleContext(base_context);
    oracle_context->setDefaultFormat("TabSeparated");
    for (const auto & [name, value] : overlay)
        oracle_context->setSetting(name, value);
    notifyReadObserver(sql, oracle_context);
    auto thread_group_switcher = switchToThreadGroupOf(oracle_context);

    /// Use the ReadBuffer/WriteBuffer executeQuery API — crash-safe because ClickHouse handles all
    /// column serialization within the pipeline internally, writing formatted text to the buffer.
    ReadBufferFromString istr(sql);
    WriteBufferFromOwnString ostr;

    try
    {
        executeQuery(istr, ostr, oracle_context, {}, QueryFlags{.internal = true});
    }
    catch (const Exception & e)
    {
        /// `result_overflow_mode=throw` makes oracle sub-queries that exceed max_result_rows /
        /// max_result_bytes throw rather than silently truncate. Signal "skipped" so the oracle
        /// never compares partial results.
        if (e.code() == ErrorCodes::TOO_MANY_ROWS || e.code() == ErrorCodes::TOO_MANY_BYTES)
            return std::nullopt;
        throw;
    }

    std::string output = ostr.str();
    if (output.size() > MAX_ORACLE_OUTPUT_SIZE)
        return std::nullopt; /// Belt-and-braces: still cap the formatted output.

    Rows rows = splitIntoRows(output);
    shapeRows(rows, shape);
    return rows;
}

OracleExec::ExecOutcome OracleExec::tryExecuteRows(
    const std::string & sql, const ContextMutablePtr & base_context,
    ResultShape shape, const SettingsOverlay & overlay)
{
    ExecOutcome outcome;
    try
    {
        auto rows = executeRows(sql, base_context, shape, overlay);
        if (rows)
            outcome.rows = std::move(rows);
        else
            outcome.overflow = true;
    }
    catch (const Exception & e)
    {
        outcome.error_code = e.code();
        outcome.error_message = e.message();
    }
    catch (...)
    {
        outcome.error_code = -1;
        outcome.error_message = getCurrentExceptionMessage(false);
    }
    return outcome;
}

std::optional<Field> OracleExec::executeScalar(
    const std::string & sql, const ContextMutablePtr & base_context,
    const SettingsOverlay & overlay)
{
    auto oracle_context = makeOracleContext(base_context);
    for (const auto & [name, value] : overlay)
        oracle_context->setSetting(name, value);
    notifyReadObserver(sql, oracle_context);
    auto thread_group_switcher = switchToThreadGroupOf(oracle_context);

    auto result = executeQuery(sql, oracle_context, QueryFlags{.internal = true});

    if (!result.second.pipeline.initialized() || !result.second.pipeline.pulling())
        return std::nullopt;

    PullingPipelineExecutor executor(result.second.pipeline);
    Block block;

    while (executor.pull(block))
    {
        if (block.rows() > 0 && block.columns() > 0)
        {
            Field scalar;
            block.getByPosition(0).column->get(0, scalar);
            /// Drain the remaining blocks so the pipeline finalizes cleanly.
            while (executor.pull(block)) {}
            return scalar;
        }
    }

    return std::nullopt;
}

bool OracleExec::executeStatement(
    const std::string & sql, const ContextMutablePtr & base_context,
    const SettingsOverlay & overlay)
{
    /// Fail-close: a fixture/DDL statement that cannot run means the oracle must not proceed.
    return !tryExecuteStatement(sql, base_context, overlay).error_code;
}

OracleExec::StatementOutcome OracleExec::tryExecuteStatement(
    const std::string & sql, const ContextMutablePtr & base_context,
    const SettingsOverlay & overlay)
{
    StatementOutcome outcome;
    try
    {
        auto oracle_context = makeOracleContext(base_context);
        for (const auto & [name, value] : overlay)
            oracle_context->setSetting(name, value);
        auto thread_group_switcher = switchToThreadGroupOf(oracle_context);

        ReadBufferFromString istr(sql);
        WriteBufferFromOwnString ostr;
        /// `user_initiated = true` keeps the statement subject to the caller's access rights even
        /// though it runs as `internal`: `QueryFlags::internal` alone makes `InterpreterCreateQuery`
        /// skip privilege checks (empty required-access list), which would let a caller that can only
        /// enable the fuzzer settings create persistent scratch tables without a `CREATE TABLE` grant.
        /// With this flag the fixture DDL is checked against the caller's privileges; a missing grant
        /// makes the statement throw and this fail-close path skips the oracle (no table created).
        executeQuery(istr, ostr, oracle_context, {}, QueryFlags{.internal = true, .user_initiated = true});
    }
    catch (const Exception & e)
    {
        outcome.error_code = e.code();
        outcome.error_message = e.message();
    }
    catch (...)
    {
        /// Ok: reported to the caller as a failure with an unknown code.
        outcome.error_code = -1;
        outcome.error_message = getCurrentExceptionMessage(false);
    }
    return outcome;
}

bool OracleExec::executeTeardownStatement(const std::string & sql, const ContextMutablePtr & base_context)
{
    try
    {
        auto oracle_context = makeOracleContext(base_context);
        auto thread_group_switcher = switchToThreadGroupOf(oracle_context);

        const char * begin = sql.data();
        const char * end = begin + sql.size();
        ParserQuery parser(end, /*allow_settings_after_format_in_insert=*/ false, /*implicit_select=*/ false);
        ASTPtr ast = parseQuery(
            parser, begin, end, "", DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        /// Only the teardown bypasses `executeQuery`: everything else a fixture runs is charged to the caller.
        const auto * drop = ast->as<ASTDropQuery>();
        if ((!drop || drop->kind != ASTDropQuery::Kind::Drop) && !ast->as<ASTDropAccessEntityQuery>())
            return false;

        auto interpreter = InterpreterFactory::instance().get(ast, oracle_context);
        BlockIO io = interpreter->execute();
        if (io.pipeline.initialized())
        {
            if (!io.pipeline.completed())
                return false;
            CompletedPipelineExecutor executor(io.pipeline);
            executor.execute();
        }
        io.onFinish();
        return true;
    }
    catch (...)
    {
        /// Ok: fail-close: the table is left behind, as when a DROP run by `executeQuery` fails.
        return false;
    }
}

std::vector<std::string> OracleExec::resultColumnTypes(const std::string & sql, const ContextMutablePtr & base_context)
{
    std::vector<std::string> types;
    try
    {
        const auto rows = executeRows(
            "DESCRIBE (" + sql + ")", base_context, ResultShape::Ordered,
            {{"describe_compact_output", Field(true)}, {"describe_include_subcolumns", Field(false)},
             {"describe_include_virtual_columns", Field(false)}});
        if (!rows)
            return {};
        for (const auto & row : *rows)
        {
            /// `name \t type`: a type name has no tab.
            const size_t tab = row.find('\t');
            if (tab == std::string::npos)
                return {};
            types.push_back(structuralTypeName(row.substr(tab + 1)));
        }
    }
    catch (...)
    {
        /// Ok: unknown types; the comparison then treats every column as one that can hold a float.
        return {};
    }
    return types;
}

bool OracleExec::isStable(
    const std::string & reference_sql, const Rows & previous,
    const ContextMutablePtr & base_context, ResultShape shape,
    const SettingsOverlay & overlay)
{
    auto again = executeRows(reference_sql, base_context, shape, overlay);
    /// Fail-close: an overflow or missing re-read is not a proven-stable read.
    return again.has_value() && *again == previous;
}

}

#include <Storages/System/StorageSystemErrors.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/Context.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/StackTrace.h>
#include <Common/SymbolsHelper.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>

#include <mutex>
#include <optional>

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_PARSE_DWARF;
}

namespace Setting
{
    extern const SettingsBool system_events_show_zero_values;
}

ColumnsDescription StorageSystemErrors::getColumnsDescription()
{
    DataTypePtr symbolized_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()));

    return ColumnsDescription
    {
        { "name",                     make_intrusive<DataTypeString>(), "Name of the error (errorCodeToName)."},
        { "code",                     make_intrusive<DataTypeInt32>(), "Code number of the error."},
        { "value",                    make_intrusive<DataTypeUInt64>(), "The number of times this error happened."},
        { "last_error_time",          make_intrusive<DataTypeDateTime>(), "The time when the last error happened."},
        { "last_error_message",       make_intrusive<DataTypeString>(), "Message for the last error."},
        { "last_error_format_string", make_intrusive<DataTypeString>(), "Format string for the last error."},
        { "last_error_trace",         make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "A stack trace of the last error. Except on FreeBSD, addresses inside the main ClickHouse binary are stored as physical file offsets, and frames outside it (shared libraries, JIT code) are stored as 0."},
        { "remote",                   make_intrusive<DataTypeUInt8>(), "Remote exception (i.e. received during one of the distributed queries)."},
        { "query_id",                 make_intrusive<DataTypeString>(), "Id of a query that caused an error (if available)." },
        { "last_error_symbols", symbolized_type, "Demangled symbol names corresponding to last_error_trace." },
        { "last_error_lines",   symbolized_type, "File names with line numbers corresponding to last_error_trace." },
    };
}

Block StorageSystemErrors::getFilterSampleBlock() const
{
    return {
        {{}, make_intrusive<DataTypeString>(), "name"},
        {{}, make_intrusive<DataTypeInt32>(), "code"},
        {{}, make_intrusive<DataTypeUInt64>(), "value"},
        {{}, make_intrusive<DataTypeDateTime>(), "last_error_time"},
        {{}, make_intrusive<DataTypeString>(), "last_error_message"},
        {{}, make_intrusive<DataTypeString>(), "last_error_format_string"},
        {{}, make_intrusive<DataTypeUInt8>(), "remote"},
        {{}, make_intrusive<DataTypeString>(), "query_id"},
    };
}

/// Whether the condition has a lambda, whose sets the walk below cannot see, or reads a set that can change while the
/// query runs (a `Set` table).
static bool hasLambdaOrSetMutableDuringQuery(const ActionsDAG & dag)
{
    for (const auto & node : dag.getNodes())
    {
        /// A lambda without captures can be folded into a constant, so check for `FunctionCapture` as well.
        if (WhichDataType(node.result_type).isFunction()
            || (node.type == ActionsDAG::ActionType::FUNCTION && typeid_cast<const FunctionCapture *>(node.function_base.get())))
            return true;

        if (node.type != ActionsDAG::ActionType::COLUMN)
            continue;

        const auto * column_set = checkAndGetColumn<const ColumnSet>(&node.column->getDataColumn());
        if (column_set && column_set->getData()->isMutableDuringQuery())
            return true;
    }
    return false;
}

void StorageSystemErrors::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    auto add_row = [&](std::string_view name, size_t code, const auto & error, bool remote)
    {
        if (error.count || context->getSettingsRef()[Setting::system_events_show_zero_values])
        {
            size_t src_index = 0;
            size_t res_index = 0;

            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(name);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(code);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(error.count);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(error.error_time_ms / 1000);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(error.message);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(error.format_string);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                Array trace_array;
                trace_array.reserve(error.trace.size());
                for (size_t i = 0; i < error.trace.size(); ++i)
                    trace_array.emplace_back(StackTrace::resolveAddressForStorage(error.trace[i]));

                res_columns[res_index]->insert(trace_array);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(remote);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(error.query_id);
                ++res_index;
            }
            ++src_index;

            /// `last_error_symbols` and `last_error_lines` require expensive symbolization
            /// (DWARF lookups), so resolve them only when at least one of the columns is requested.
            const bool need_symbols = columns_mask[src_index];
            ++src_index;
            const bool need_lines = columns_mask[src_index];
            ++src_index;
            if (need_symbols || need_lines)
            {
                IColumn * symbols_column = nullptr;
                if (need_symbols)
                {
                    symbols_column = res_columns[res_index].get();
                    ++res_index;
                }
                IColumn * lines_column = nullptr;
                if (need_lines)
                {
                    lines_column = res_columns[res_index].get();
                    ++res_index;
                }
                const size_t symbols_old_size = symbols_column ? symbols_column->size() : 0;
                const size_t lines_old_size = lines_column ? lines_column->size() : 0;

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
                /// These two columns are diagnostic sugar: a failure to parse DWARF debug info must not
                /// make the whole `system.errors` table unreadable, so it is reported to the server log
                /// and the columns are left empty. Any other exception propagates.
                std::optional<std::pair<std::vector<String>, std::vector<String>>> symbolized;
                if (!error.trace.empty())
                {
                    try
                    {
                        symbolized = symbolizeTrace(error.trace.data(), error.trace.size(), need_symbols, need_lines);
                    }
                    catch (const Exception & e)
                    {
                        if (e.code() != ErrorCodes::CANNOT_PARSE_DWARF)
                            throw;

                        /// Symbolization fails for the whole binary rather than for a single address,
                        /// so report it only once instead of flooding the log on every query.
                        static std::once_flag reported;
                        std::call_once(reported, []
                        {
                            tryLogCurrentException(
                                getLogger("StorageSystemErrors"),
                                "Cannot symbolize the stack trace for system.errors, "
                                "last_error_symbols and/or last_error_lines will be empty");
                        });
                    }
                }

                /// Insert outside of the `try`: `ColumnArray::insert` appends nested elements before the offset,
                /// so an exception (e.g. `MEMORY_LIMIT_EXCEEDED`) thrown here must propagate, not leave a partial row.
                if (symbolized)
                {
                    if (symbols_column)
                        symbols_column->insert(Array(symbolized->first.begin(), symbolized->first.end()));
                    if (lines_column)
                        lines_column->insert(Array(symbolized->second.begin(), symbolized->second.end()));
                }
#endif
                /// Fill whatever was not inserted above (no trace, unsupported platform, or a DWARF failure),
                /// keeping all columns of the row the same size.
                if (symbols_column && symbols_column->size() == symbols_old_size)
                    symbols_column->insertDefault();
                if (lines_column && lines_column->size() == lines_old_size)
                    lines_column->insertDefault();
            }
        }
    };

    struct ErrorRow
    {
        std::string_view name;
        ErrorCodes::ErrorCode code;
        ErrorCodes::Error error;
        bool remote;
    };

    /// Positions of `last_error_symbols` and `last_error_lines` in getColumnsDescription().
    constexpr size_t last_error_symbols_position = 9;
    constexpr size_t last_error_lines_position = 10;

    /// Rows the condition rejects are dropped before the expensive symbolization.
    Block block;
    std::optional<ActionsDAG> filter_dag;
    if (predicate && (columns_mask[last_error_symbols_position] || columns_mask[last_error_lines_position]))
    {
        block = getFilterSampleBlock();
        filter_dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(predicate, &block, context);

        /// A set that is not built yet, or one that can change before the filter above runs, cannot drop rows here.
        if (filter_dag && (hasLambdaOrSetMutableDuringQuery(*filter_dag) || !VirtualColumnUtils::buildSetsForDAG(*filter_dag, context)))
            filter_dag.reset();
    }

    const bool show_zero_values = context->getSettingsRef()[Setting::system_events_show_zero_values];
    std::vector<ErrorRow> rows;
    for (const auto code : ErrorCodes::getCodes())
    {
        std::string_view name = ErrorCodes::getName(code);

        /// Custom error codes have no name, and are not shown here.
        if (name.empty())
            continue;

        /// Without the pre-filter, add the rows right away, so only one error pair is held at a time.
        if (!filter_dag)
        {
            const auto & error = ErrorCodes::values[code].get();
            add_row(name, code, error.local, /* remote= */ false);
            add_row(name, code, error.remote, /* remote= */ true);
            continue;
        }

        auto error = ErrorCodes::values[code].get();
        if (error.local.count || show_zero_values)
            rows.push_back({name, code, std::move(error.local), /* remote= */ false});
        if (error.remote.count || show_zero_values)
            rows.push_back({name, code, std::move(error.remote), /* remote= */ true});
    }

    if (filter_dag)
    {
        MutableColumns columns;
        for (const auto & column : block)
            columns.push_back(column.type->createColumn());
        auto idx_column = ColumnUInt64::create();

        for (size_t i = 0; i < rows.size(); ++i)
        {
            const auto & [name, code, error, remote] = rows[i];
            columns[0]->insert(name);
            columns[1]->insert(code);
            columns[2]->insert(error.count);
            columns[3]->insert(error.error_time_ms / 1000);
            columns[4]->insert(error.message);
            columns[5]->insert(error.format_string);
            columns[6]->insert(remote);
            columns[7]->insert(error.query_id);
            idx_column->insertValue(i);
        }

        for (size_t i = 0; i < columns.size(); ++i)
            block.getByPosition(i).column = std::move(columns[i]);
        block.insert({std::move(idx_column), make_intrusive<DataTypeUInt64>(), "_idx"});

        VirtualColumnUtils::filterBlockWithExpression(VirtualColumnUtils::buildFilterExpression(std::move(*filter_dag), context), block);

        const auto & kept = assert_cast<const ColumnUInt64 &>(*block.getByName("_idx").column).getData();
        std::vector<ErrorRow> kept_rows;
        kept_rows.reserve(kept.size());
        for (const auto i : kept)
            kept_rows.push_back(std::move(rows[i]));
        rows = std::move(kept_rows);
    }

    for (const auto & row : rows)
        add_row(row.name, row.code, row.error, row.remote);
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemErrors) }

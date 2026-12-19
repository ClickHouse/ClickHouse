#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/PredicateStatisticsLog.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>


namespace DB
{

namespace
{

ASTPtr codecZSTD(UInt64 level)
{
    return makeASTFunction("CODEC",
        makeASTFunction("ZSTD", make_intrusive<ASTLiteral>(level)));
}

ASTPtr codecDeltaZSTD(UInt64 delta_bytes)
{
    return makeASTFunction("CODEC",
        makeASTFunction("Delta", make_intrusive<ASTLiteral>(delta_bytes)),
        makeASTFunction("ZSTD", make_intrusive<ASTLiteral>(UInt64(1))));
}

}

ColumnsDescription PredicateStatisticsLogElement::getColumnsDescription()
{
    auto lc_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    auto array_lc_string = make_intrusive<DataTypeArray>(lc_string);
    auto array_uint64 = make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>());
    auto array_float64 = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>());

    return ColumnsDescription
    {
        {
            "hostname",
            lc_string,
            codecZSTD(1),
            "Hostname of the server executing the query."
        },
        {
            "clickhouse_version",
            lc_string,
            codecZSTD(1),
            "Version of the ClickHouse server that produced the row."
        },
        {
            "system_processor",
            lc_string,
            codecZSTD(1),
            "CPU architecture of the ClickHouse server that produced the row."
        },
        {
            "event_date",
            make_intrusive<DataTypeDate>(),
            codecDeltaZSTD(2),
            "Event date."
        },
        {
            "event_time",
            make_intrusive<DataTypeDateTime>(),
            codecDeltaZSTD(4),
            "Timestamp when this log entry was written."
        },
        {
            "database",
            lc_string,
            codecZSTD(1),
            "Database name of the target table."
        },
        {
            "table",
            lc_string,
            codecZSTD(1),
            "Table name of the target table."
        },
        {
            "query_id",
            make_intrusive<DataTypeString>(),
            codecZSTD(1),
            "Query ID for linking back to query_log."
        },
        {
            "predicate_expression",
            make_intrusive<DataTypeString>(),
            codecZSTD(1),
            "Whole filter expression handled by this prewhere/filter step (ActionsDAG dump)."
        },
        {
            "input_rows",
            make_intrusive<DataTypeUInt64>(),
            codecZSTD(1),
            "Rows entering this prewhere/filter step."
        },
        {
            "passed_rows",
            make_intrusive<DataTypeUInt64>(),
            codecZSTD(1),
            "Rows surviving this prewhere/filter step."
        },
        {
            "filter_selectivity",
            make_intrusive<DataTypeFloat64>(),
            codecZSTD(1),
            "Selectivity of this step: passed_rows / input_rows."
        },

        {
            "total_input_rows",
            make_intrusive<DataTypeUInt64>(),
            codecZSTD(1),
            "Rows entering the first prewhere step (total rows read from granules)."
        },
        {
            "total_passed_rows",
            make_intrusive<DataTypeUInt64>(),
            codecZSTD(1),
            "Rows surviving all prewhere steps (rows delivered to the query)."
        },
        {
            "total_selectivity",
            make_intrusive<DataTypeFloat64>(),
            codecZSTD(1),
            "Selectivity of the whole predicate: total_passed_rows / total_input_rows."
        },

        {
            "index_names",
            array_lc_string,
            codecZSTD(1),
            "Names of indexes applied, e.g. ['PrimaryKey', 'idx_bf_status'] (index rows only)."
        },
        {
            "index_types",
            array_lc_string,
            codecZSTD(1),
            "Types of indexes applied: PrimaryKey, Skip, MinMax, Partition (index rows only)."
        },
        {
            "total_granules",
            array_uint64,
            codecZSTD(1),
            "Granules entering each index stage (index rows only)."
        },
        {
            "granules_after",
            array_uint64,
            codecZSTD(1),
            "Granules remaining after each index stage (index rows only)."
        },
        {
            "index_selectivities",
            array_float64,
            codecZSTD(1),
            "Per-index selectivity: granules_after / total_granules (index rows only)."
        }
    };
}

void PredicateStatisticsLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(event_date);
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(database);
    ++i;
    columns[i]->insert(table);
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(predicate_expression);
    ++i;

    columns[i]->insert(input_rows);
    ++i;
    columns[i]->insert(passed_rows);
    ++i;
    columns[i]->insert(filter_selectivity);
    ++i;

    columns[i]->insert(total_input_rows);
    ++i;
    columns[i]->insert(total_passed_rows);
    ++i;
    columns[i]->insert(total_selectivity);
    ++i;

    /// index-level arrays
    auto fill_string_array = [](const std::vector<String> & data, IColumn & column)
    {
        auto & arr_col = typeid_cast<ColumnArray &>(column);
        auto & lc_data = typeid_cast<ColumnLowCardinality &>(arr_col.getData());
        for (const auto & val : data)
            lc_data.insertData(val.data(), val.size());
        arr_col.getOffsets().push_back(arr_col.getOffsets().back() + data.size());
    };

    auto fill_uint64_array = [](const std::vector<UInt64> & data, IColumn & column)
    {
        auto & arr_col = typeid_cast<ColumnArray &>(column);
        auto & num_data = typeid_cast<ColumnUInt64 &>(arr_col.getData()).getData();
        for (auto val : data)
            num_data.push_back(val);
        arr_col.getOffsets().push_back(arr_col.getOffsets().back() + data.size());
    };

    auto fill_float64_array = [](const std::vector<Float64> & data, IColumn & column)
    {
        auto & arr_col = typeid_cast<ColumnArray &>(column);
        auto & num_data = typeid_cast<ColumnFloat64 &>(arr_col.getData()).getData();
        for (auto val : data)
            num_data.push_back(val);
        arr_col.getOffsets().push_back(arr_col.getOffsets().back() + data.size());
    };

    fill_string_array(index_names, *columns[i]);
    ++i;
    fill_string_array(index_types, *columns[i]);
    ++i;
    fill_uint64_array(total_granules, *columns[i]);
    ++i;
    fill_uint64_array(granules_after, *columns[i]);
    ++i;
    fill_float64_array(index_selectivities, *columns[i]);
    ++i;
}

}

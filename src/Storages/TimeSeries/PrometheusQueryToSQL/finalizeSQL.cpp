#include <Storages/TimeSeries/PrometheusQueryToSQL/finalizeSQL.h>

#include <IO/WriteHelpers.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkSharedSubqueriesAreMaterialized.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getSortOrder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    [[noreturn]] void throwCannotFinalize(const SQLQueryPiece & result, const ConverterContext & context)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Cannot finalize expression {} with type: {}, store method: {}, start_time: {}, end_time: {}, step: {}",
                        getPromQLText(result, context),
                        result.type,
                        result.store_method,
                        toString(result.start_time, context.result_timestamp_scale),
                        toString(result.end_time, context.result_timestamp_scale),
                        toString(result.step, context.result_timestamp_scale));
    }

    /// CAST(<the default value of `type`>, '<type>') AS <name>, e.g. NULL of a `Nullable` type or [] of an `Array`.
    ASTPtr makeDefaultValueColumn(const String & name, const DataTypePtr & type)
    {
        ASTPtr column = makeASTFunction(
            "CAST", make_intrusive<ASTLiteral>(type->getDefault()), make_intrusive<ASTLiteral>(type->getName()));
        column->setAlias(name);
        return column;
    }

    /// Finalizes a SQL query returning a scalar as two columns "time", "value".
    ASTPtr finalizeScalarAsSQL(SQLQueryPiece && result, ConverterContext & context)
    {
        chassert(result.type == ResultType::SCALAR);

        ASTPtr value;

        switch (result.store_method)
        {
            case StoreMethod::EMPTY:
            {
                throwCannotFinalize(result, context);
            }

            case StoreMethod::CONST_SCALAR:
            {
                /// SELECT <start_time> AS timestamp,
                ///        <scalar_value> AS value

                /// <scalar_value> AS value
                value = timeSeriesScalarToAST(result.scalar_value);
                value->setAlias(ColumnNames::Value);
                break;
            }

            case StoreMethod::SINGLE_SCALAR:
            {
                /// SELECT <start_time> AS timestamp,
                ///        value::Float64 AS value
                /// FROM <subquery>

                /// value::Float64 AS value
                value = timeSeriesScalarASTCast(make_intrusive<ASTIdentifier>(ColumnNames::Value));
                value->setAlias(ColumnNames::Value);
                break;
            }

            case StoreMethod::SCALAR_GRID:
            {
                /// SELECT <start_time> AS timestamp,
                ///        values[1]::Float64 AS value
                /// FROM <scalar_grid>

                /// values[1] AS value
                value = timeSeriesScalarASTCast(
                    makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u)));
                value->setAlias(ColumnNames::Value);
                break;
            }

            case StoreMethod::CONST_STRING:
            case StoreMethod::VECTOR_GRID:
            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            case StoreMethod::TIMESTAMP_AND_VALUE:
            {
                /// Can't get in here because these store methods are incompatible with ResultType::SCALAR.
                throwUnexpectedStoreMethod(result, context);
            }
        }

        chassert(value);

        if (result.start_time != result.end_time)
            throwCannotFinalize(result, context);

        /// <start_time> AS timestamp
        ASTPtr timestamp = timeSeriesTimestampToAST(result.start_time, context.result_timestamp_type);
        timestamp->setAlias(ColumnNames::Timestamp);

        SelectQueryBuilder builder;
        builder.select_list.push_back(std::move(timestamp));
        builder.select_list.push_back(std::move(value));

        builder.with = std::move(context.subqueries);
        if (result.select_query)
        {
            builder.with.emplace_back(SQLSubquery{builder.with.size(), std::move(result.select_query), SQLSubqueryType::TABLE});
            builder.from_table = builder.with.back().name;
        }

        return builder.getSelectQuery();
    }


    /// Finalizes a SQL query returning a string as two columns "time", "value".
    ASTPtr finalizeStringAsSQL(SQLQueryPiece && result, ConverterContext & context)
    {
        chassert(result.type == ResultType::STRING);

        /// SELECT <start_time> AS timestamp,
        ///        'string_value' AS value

        if (result.store_method != StoreMethod::CONST_STRING)
        {
            /// Can't get in here because other store methods are incompatible with ResultType::STRING.
            throwUnexpectedStoreMethod(result, context);
        }

        if (result.start_time != result.end_time)
            throwCannotFinalize(result, context);

        ASTPtr timestamp = timeSeriesTimestampToAST(result.start_time, context.result_timestamp_type);
        timestamp->setAlias(ColumnNames::Timestamp);

        ASTPtr value = make_intrusive<ASTLiteral>(result.string_value);
        value->setAlias(ColumnNames::Value);

        SelectQueryBuilder builder;
        builder.select_list.push_back(std::move(timestamp));
        builder.select_list.push_back(std::move(value));

        builder.with = std::move(context.subqueries);
        if (result.select_query)
        {
            builder.with.emplace_back(SQLSubquery{builder.with.size(), std::move(result.select_query), SQLSubqueryType::TABLE});
            builder.from_table = builder.with.back().name;
        }

        return builder.getSelectQuery();
    }


    /// Finalizes a SQL query returning an instant vector as columns "tags", "time", "value", and "histogram" over a table storing native
    /// histograms.
    ASTPtr finalizeInstantVectorAsSQL(SQLQueryPiece && result, ConverterContext & context)
    {
        chassert(result.type == ResultType::INSTANT_VECTOR);

        ASTPtr tags;
        ASTPtr value;
        ASTPtr histogram;
        ASTPtr where;

        switch (result.store_method)
        {
            case StoreMethod::EMPTY:
            {
                /// SELECT *[, CAST(NULL, '<histogram type>') AS histogram]
                /// FROM null('tags Map(String, String), timestamp result_timestamp_type, value <value type>')
                SelectQueryBuilder builder;
                builder.select_list.push_back(make_intrusive<ASTAsterisk>());

                /// Not in the structure: `null` checks its types with the settings of the query context, where
                /// `Nullable(Tuple)` may be disabled. It's still ok to create the column, because the setting
                /// protects user query, not generated result columns.
                if (context.result_histogram_type)
                    builder.select_list.push_back(makeDefaultValueColumn(ColumnNames::Histogram, context.result_histogram_type));

                String structure = fmt::format("{} Map(String, String), {} {}, {} {}",
                    ColumnNames::Tags,
                    ColumnNames::Timestamp, context.result_timestamp_type->getName(),
                    ColumnNames::Value, context.result_value_type->getName());

                builder.from_table_function = makeASTFunction("null", make_intrusive<ASTLiteral>(std::move(structure)));

                return builder.getSelectQuery();
            }

            case StoreMethod::CONST_SCALAR:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        <start_time> AS timestamp,
                ///        <scalar_value> AS value

                /// <scalar_value>
                value = timeSeriesScalarToAST(result.scalar_value);
                break;
            }

            case StoreMethod::SINGLE_SCALAR:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        <start_time> AS timestamp,
                ///        value::Float64 AS value
                /// FROM <subquery>

                /// value::Float64
                value = timeSeriesScalarASTCast(make_intrusive<ASTIdentifier>(ColumnNames::Value));
                break;
            }

            case StoreMethod::SCALAR_GRID:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        <start_time> AS timestamp,
                ///        values[1]::Float64 AS value
                /// FROM <scalar_grid>

                /// values[1]::Float64
                value = timeSeriesScalarASTCast(
                    makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u)));
                break;
            }

            case StoreMethod::VECTOR_GRID:
            {
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        <start_time> AS timestamp,
                ///        assumeNotNull(values[1])::Float64 AS value
                /// FROM <vector_grid>
                /// WHERE isNotNull(values[1])

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                /// assumeNotNull(values[1])::Float64
                value = timeSeriesScalarASTCast(
                    makeASTFunction(
                        "assumeNotNull",
                        makeASTFunction(
                            "arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u))));

                /// WHERE isNotNull(values[1])
                where = makeASTFunction(
                    "isNotNull",
                    makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u)));
                break;
            }

            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
            {
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        <start_time> AS timestamp,
                ///        values[1] AS value,
                ///        histograms[1] AS histogram
                /// FROM <vector_grid_with_histograms>
                /// WHERE isNotNull(values[1]) OR isNotNull(histograms[1])
                ///
                /// The grid has one point. `values[1]` is NULL where a histogram is the newest sample of the series, and `histograms[1]`
                /// where a float sample is; an empty array (no sample of its kind won at any point, see
                /// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS) gives NULL too. A row with neither is a series whose newest sample is a stale
                /// marker. The elements of the histogram grid have the type of the column `histogram`.

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                const auto first_element = [](const char * grid_name)
                {
                    return makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(grid_name), make_intrusive<ASTLiteral>(1u));
                };

                /// values[1]
                value = first_element(ColumnNames::Values);

                /// histograms[1] AS histogram
                histogram = first_element(ColumnNames::Histograms);
                histogram->setAlias(ColumnNames::Histogram);

                /// WHERE isNotNull(values[1]) OR isNotNull(histograms[1])
                where = makeASTFunction(
                    "or",
                    makeASTFunction("isNotNull", first_element(ColumnNames::Values)),
                    makeASTFunction("isNotNull", first_element(ColumnNames::Histograms)));
                break;
            }

            case StoreMethod::CONST_STRING:
            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            case StoreMethod::TIMESTAMP_AND_VALUE:
            {
                /// Can't get in here because these store methods are incompatible with ResultType::INSTANT_VECTOR.
                throwUnexpectedStoreMethod(result, context);
            }
        }

        chassert(value);
        chassert(context.result_value_type);

        /// The column must have the type `getResultColumns` declares. Cast to the same type is a no-op.
        value = makeASTFunction("CAST", std::move(value), make_intrusive<ASTLiteral>(context.result_value_type->getName()));
        value->setAlias(ColumnNames::Value);

        if (!tags)
        {
            /// materialize(map()::Map(String, String)) AS tags
            tags = makeASTFunction(
                "materialize",
                makeASTFunction("CAST", makeASTFunction("map"), make_intrusive<ASTLiteral>("Map(String, String)")));
            tags->setAlias(ColumnNames::Tags);
        }

        if (result.start_time != result.end_time)
            throwCannotFinalize(result, context);

        /// <start_time> AS timestamp
        ASTPtr timestamp = timeSeriesTimestampToAST(result.start_time, context.result_timestamp_type);
        timestamp->setAlias(ColumnNames::Timestamp);

        SelectQueryBuilder builder;
        builder.select_list.push_back(std::move(tags));
        builder.select_list.push_back(std::move(timestamp));
        builder.select_list.push_back(std::move(value));
        /// Only a root of StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS has histogram samples (see selectorRequestsHistograms).
        chassert(!histogram || context.result_histogram_type);
        if (context.result_histogram_type)
            builder.select_list.push_back(
                histogram ? std::move(histogram) : makeDefaultValueColumn(ColumnNames::Histogram, context.result_histogram_type));

        builder.where = std::move(where);

        /// The order depends on the root of the query, see `getSortOrder`.
        if (auto sort_order = getSortOrder(result))
        {
            builder.order_by = std::move(sort_order->keys);
            builder.order_direction = sort_order->direction;
        }

        builder.with = std::move(context.subqueries);
        if (result.select_query)
        {
            builder.with.emplace_back(SQLSubquery{builder.with.size(), std::move(result.select_query), SQLSubqueryType::TABLE});
            builder.from_table = builder.with.back().name;
        }

        return builder.getSelectQuery();
    }


    /// Finalizes a SQL query returning a range vector as two columns "tags", "samples", and "histograms" over a table storing
    /// native histograms.
    ASTPtr finalizeRangeVectorAsSQL(SQLQueryPiece && result, ConverterContext & context)
    {
        chassert(result.type == ResultType::RANGE_VECTOR);

        const auto * samples_outer_column_name = ColumnNames::getOuterSamples(context.time_series_version);

        ASTPtr tags;
        ASTPtr time_series;
        ASTPtr values;
        ASTPtr histograms;
        ASTPtr where;
        ASTs group_by;
        ASTPtr having;

        switch (result.store_method)
        {
            case StoreMethod::EMPTY:
            {
                /// SELECT * FROM null('tags Map(String, String), samples Array(Tuple(result_timestamp_type, Float64))[, histograms <type>]')
                SelectQueryBuilder builder;
                builder.select_list.push_back(make_intrusive<ASTAsterisk>());

                String structure = fmt::format("{} Map(String, String), {} Array(Tuple({}, Float64))",
                    ColumnNames::Tags,
                    samples_outer_column_name, context.result_timestamp_type->getName());
                if (context.result_histograms_type)
                    structure += fmt::format(", {} {}", ColumnNames::Histograms, context.result_histograms_type->getName());

                builder.from_table_function = makeASTFunction("null", make_intrusive<ASTLiteral>(std::move(structure)));

                return builder.getSelectQuery();
            }

            case StoreMethod::CONST_SCALAR:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>,
                ///                           arrayResize([], <count_of_time_steps>, <scalar_value>)) AS samples

                /// arrayResize([], <count_of_time_steps>, <scalar_value>)
                values = makeASTFunction(
                    "arrayResize",
                    make_intrusive<ASTLiteral>(Array{}),
                    make_intrusive<ASTLiteral>(stepsInTimeSeriesRange(result.start_time, result.end_time, result.step)),
                    timeSeriesScalarToAST(result.scalar_value));
                break;
            }

            case StoreMethod::SINGLE_SCALAR:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>,
                ///                           arrayResize([], <count_of_time_steps>, value::Float64)) AS samples
                /// FROM <subquery>

                /// arrayResize([], <count_of_time_steps>, value)
                values = makeASTFunction(
                    "arrayResize",
                    make_intrusive<ASTLiteral>(Array{}),
                    make_intrusive<ASTLiteral>(stepsInTimeSeriesRange(result.start_time, result.end_time, result.step)),
                    timeSeriesScalarASTCast(make_intrusive<ASTIdentifier>(ColumnNames::Value)));
                break;
            }

            case StoreMethod::SCALAR_GRID:
            {
                /// SELECT materialize(map()::Map(String, String)) AS tags,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>,
                ///                           values::Array(Float64)) AS samples
                /// FROM <scalar_grid>

                /// values::Array(Float64)
                values = makeASTFunction(
                    "CAST",
                    make_intrusive<ASTIdentifier>(ColumnNames::Values),
                    make_intrusive<ASTLiteral>("Array(Float64)"));
                break;
            }

            case StoreMethod::VECTOR_GRID:
            {
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>, values::Array(Nullable(Float64))) AS samples
                /// FROM <vector_grid>
                /// WHERE notEmpty(samples)

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                /// values::Array(Nullable(Float64))
                values = makeASTFunction(
                    "CAST",
                    make_intrusive<ASTIdentifier>(ColumnNames::Values),
                    make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));

                where = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(samples_outer_column_name));
                break;
            }

            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
            {
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>, values) AS samples,
                ///        timeSeriesFromGrid(<start_time>, <end_time>, <step>, histograms) AS histograms
                /// FROM <vector_grid_with_histograms>
                /// WHERE notEmpty(samples) OR notEmpty(histograms)
                ///
                /// Either array is empty for a series without a sample of its kind at any grid point (see
                /// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS), which `timeSeriesFromGrid` turns into an empty array.

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                values = make_intrusive<ASTIdentifier>(ColumnNames::Values);

                /// timeSeriesFromGrid(<start_time>, <end_time>, <step>, histograms) AS histograms: the histograms as the result stores
                /// them (see src/Functions/TimeSeries/timeSeriesRange.cpp).
                histograms = makeASTFunction(
                    "timeSeriesFromGrid",
                    timeSeriesTimestampToAST(result.start_time, context.result_timestamp_type),
                    timeSeriesTimestampToAST(result.end_time, context.result_timestamp_type),
                    timeSeriesDurationToAST(result.step, context.result_timestamp_type),
                    make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
                histograms->setAlias(ColumnNames::Histograms);

                /// WHERE notEmpty(samples) OR notEmpty(histograms)
                where = makeASTFunction(
                    "or",
                    makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(samples_outer_column_name)),
                    makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
                break;
            }

            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            {
                /// Two steps are here to avoid a name conflict: the input column and the merged array have the same name `samples`,
                /// so in a single step `notEmpty(samples)` in HAVING would bind to the alias by default but to the input column
                /// under prefer_column_name_to_alias, which is not allowed in HAVING.
                const bool with_histograms = (result.store_method == StoreMethod::SAMPLES_WITH_HISTOGRAMS);

                /// Step 1: Merge the rows of each series into one array of samples, and one of histograms for a range selector
                /// reading them (the whole query is the range selector, see selectorRequestsHistograms).
                ///
                /// SELECT group, timeSeriesGroupArray(samples) AS samples[, timeSeriesGroupArray(histograms) AS histograms]
                /// FROM <samples_data>
                /// GROUP BY group
                {
                    context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(result.select_query), SQLSubqueryType::TABLE});

                    SelectQueryBuilder builder;
                    builder.from_table = context.subqueries.back().name;
                    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
                    builder.select_list.push_back(makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(ColumnNames::Samples)));
                    builder.select_list.back()->setAlias(ColumnNames::Samples);
                    if (with_histograms)
                    {
                        builder.select_list.push_back(
                            makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
                        builder.select_list.back()->setAlias(ColumnNames::Histograms);
                    }
                    builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

                    result.select_query = builder.getSelectQuery();
                }

                /// Step 2: Convert the groups to tags, cast the samples and skip the series whose arrays became empty after
                /// the stale markers were filtered out.
                ///
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        CAST(samples, 'Array(Tuple(result_timestamp_type, Float64))') AS samples
                ///        [, CAST(histograms, '<result histograms type>') AS histograms]
                /// FROM <step1>
                /// WHERE notEmpty(samples) [OR notEmpty(histograms)]

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                /// CAST(samples, 'Array(Tuple(result_timestamp_type, Float64))') AS samples
                /// The values can be Float32 (see the comment for StoreMethod::SAMPLES),
                /// so we cast the merged arrays, which is cheaper than casting the samples before aggregation.
                time_series = makeASTFunction(
                    "CAST",
                    make_intrusive<ASTIdentifier>(ColumnNames::Samples),
                    make_intrusive<ASTLiteral>(fmt::format("Array(Tuple({}, Float64))", context.result_timestamp_type->getName())));
                time_series->setAlias(samples_outer_column_name);

                where = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Samples));

                if (with_histograms)
                {
                    /// CAST(histograms, '<result histograms type>') AS histograms: the timestamps get the type of the result.
                    histograms = makeASTFunction(
                        "CAST",
                        make_intrusive<ASTIdentifier>(ColumnNames::Histograms),
                        make_intrusive<ASTLiteral>(context.result_histograms_type->getName()));
                    histograms->setAlias(ColumnNames::Histograms);

                    where = makeASTFunction(
                        "or", std::move(where), makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
                }

                break;
            }

            case StoreMethod::TIMESTAMP_AND_VALUE:
            {
                /// SELECT timeSeriesGroupToTags(group) AS tags,
                ///        CAST(timeSeriesGroupArray(timestamp, value), 'Array(Tuple(result_timestamp_type, Float64))') AS samples
                /// FROM <samples_data>
                /// GROUP BY group
                /// HAVING notEmpty(samples)

                /// timeSeriesGroupToTags(group) AS tags
                tags = makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group));
                tags->setAlias(ColumnNames::Tags);

                /// CAST(timeSeriesGroupArray(timestamp, value), 'Array(Tuple(result_timestamp_type, Float64))') AS samples
                /// The column `value` can be Float32 (see the comment for StoreMethod::TIMESTAMP_AND_VALUE),
                /// so we cast the aggregated arrays, which is cheaper than casting the samples before aggregation.
                time_series = makeASTFunction(
                    "CAST",
                    makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(ColumnNames::Timestamp), make_intrusive<ASTIdentifier>(ColumnNames::Value)),
                    make_intrusive<ASTLiteral>(fmt::format("Array(Tuple({}, Float64))", context.result_timestamp_type->getName())));
                time_series->setAlias(samples_outer_column_name);

                group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
                having = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(samples_outer_column_name));

                break;
            }

            case StoreMethod::CONST_STRING:
            {
                /// Can't get in here because CONST_STRING is incompatible with ResultType::RANGE_VECTOR.
                throwUnexpectedStoreMethod(result, context);
            }
        }

        chassert(time_series || values);
        chassert(!histograms || context.result_histograms_type);

        if (!tags)
        {
            /// materialize(map()::Map(String, String)) AS tags
            tags = makeASTFunction(
                "materialize",
                makeASTFunction("CAST", makeASTFunction("map"), make_intrusive<ASTLiteral>("Map(String, String)")));
            tags->setAlias(ColumnNames::Tags);
        }

        if (!time_series)
        {
            /// timeSeriesFromGrid(<start_time>, <end_time>, <step>, <values>) AS samples
            chassert(values);
            time_series = makeASTFunction(
                    "timeSeriesFromGrid",
                    timeSeriesTimestampToAST(result.start_time, context.result_timestamp_type),
                    timeSeriesTimestampToAST(result.end_time, context.result_timestamp_type),
                    timeSeriesDurationToAST(result.step, context.result_timestamp_type),
                    std::move(values));
            time_series->setAlias(samples_outer_column_name);
        }

        SelectQueryBuilder builder;
        builder.select_list.push_back(std::move(tags));
        builder.select_list.push_back(std::move(time_series));
        /// Only a root of a store method with histograms has histogram samples (see selectorRequestsHistograms).
        if (context.result_histograms_type)
            builder.select_list.push_back(
                histograms ? std::move(histograms) : makeDefaultValueColumn(ColumnNames::Histograms, context.result_histograms_type));

        builder.where = std::move(where);
        builder.group_by = std::move(group_by);
        builder.having = std::move(having);

        /// Data from range queries comes sorted alphabetically by tags.
        builder.order_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Tags));
        builder.order_direction = 1;

        builder.with = std::move(context.subqueries);
        if (result.select_query)
        {
            builder.with.emplace_back(SQLSubquery{builder.with.size(), std::move(result.select_query), SQLSubqueryType::TABLE});
            builder.from_table = builder.with.back().name;
        }

        return builder.getSelectQuery();
    }

}


ASTPtr finalizeSQL(SQLQueryPiece && result, ConverterContext & context)
{
    ASTPtr res;

    switch (result.type)
    {
        case ResultType::SCALAR:
            res = finalizeScalarAsSQL(std::move(result), context);
            break;
        case ResultType::STRING:
            res = finalizeStringAsSQL(std::move(result), context);
            break;
        case ResultType::INSTANT_VECTOR:
            res = finalizeInstantVectorAsSQL(std::move(result), context);
            break;
        case ResultType::RANGE_VECTOR:
            res = finalizeRangeVectorAsSQL(std::move(result), context);
            break;
    }

    if (!res)
        UNREACHABLE();

    checkSharedSubqueriesAreMaterialized(res);

    return res;
}

}

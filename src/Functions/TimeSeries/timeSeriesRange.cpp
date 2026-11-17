#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TimezoneMixin.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnsCommon.h>
#include <Common/assert_cast.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Interpreters/Context.h>
#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>

#include <optional>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 function_range_max_elements_in_block;
}

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesRange(start_timestamp, end_timestamp, step) returns a range of timestamps
/// [start_timestamp, start_timestamp + step, start_timestamp + 2 * step, ..., end_timestamp].
///
/// Function timeSeriesFromGrid(start_timestamp, end_timestamp, step, [value1, value2, value3, ..., valueN]) converts array of values [value1, value2, value3, ...]
/// to array of tuples [(start_timestamp, value1), (start_timestamp + step, value2), (start_timestamp + 2 * step, value3), ..., (end_timestamp, valueN)].
/// The values can also be the histogram grid of `timeSeriesLastToGrid(samples, histograms)` (see
/// TimeSeriesHistogramsColumns::getHistogramGridType): then the result holds the stored histogram tuples of the grid points whose
/// element isn't NULL, `(timestamp, <payload>)`. An empty array of either kind gives an empty array.
template <bool with_values>
class FunctionTimeSeriesRange final : public IFunction
{
public:
    static constexpr auto name = with_values ? "timeSeriesFromGrid" : "timeSeriesRange";

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTimeSeriesRange<with_values>>(std::move(context)); }

    explicit FunctionTimeSeriesRange(ContextPtr context)
        : max_elements(context->getSettingsRef()[Setting::function_range_max_elements_in_block])
    {
    }

    /// Like `range`: the result is built point by point, so without this bound a huge range (e.g. a start
    /// timestamp of 1970 from a failed conversion and a sub-second step) runs for minutes before the
    /// memory limit stops it.
    const size_t max_elements;

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return with_values ? 4 : 3; }
    [[nodiscard]] bool isDeterministic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Documentation-only — both variants produce a timestamp array tagged
    /// with the broadest decimal-scale among the inputs (e.g. a `DateTime64(3)`
    /// argument promotes the result), which isn't expressible in the DSL.
    /// `timeSeriesFromGrid` wraps each timestamp with the matching value from
    /// the trailing `Array(Float*)` / `Array(Nullable(Float*))` argument, or
    /// returns the stored histogram tuples for a histogram grid.
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (with_values)
            return "(DateTime | DateTime64 | UInt32,"
                   " DateTime | DateTime64 | UInt32,"
                   " Decimal | NativeInteger,"
                   " Array) -> Array(Tuple(DateTime64, Any))";
        else
            return "(DateTime | DateTime64 | UInt32,"
                   " DateTime | DateTime64 | UInt32,"
                   " Decimal | NativeInteger) -> Array(DateTime64)";
    }

    /// The declarative signature above is documentation-only: the exact result type is not
    /// expressible in the DSL, so the `ColumnsWithTypeAndName` override below is authoritative.
    /// Route the types-only path to it as well, so the base
    /// `IFunction::getReturnTypeImpl(DataTypes)` never applies the documentation string (which
    /// would reject valid calls or evaluate an uncaptured return-type name).
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkDataTypes(arguments);

        const auto & start_timestamp_type = arguments[0].type;
        const auto & end_timestamp_type = arguments[1].type;
        const auto & step_type = arguments[2].type;

        UInt32 timestamp_scale = 0;
        if (isDateTime64(start_timestamp_type))
            timestamp_scale = std::max(timestamp_scale, getDecimalScale(*start_timestamp_type));
        if (isDateTime64(end_timestamp_type))
            timestamp_scale = std::max(timestamp_scale, getDecimalScale(*end_timestamp_type));
        if (isDecimal(step_type))
            timestamp_scale = std::max(timestamp_scale, getDecimalScale(*step_type));

        DataTypePtr timestamp_type;
        if (timestamp_scale > 0)
        {
            if (const auto * timezone = dynamic_cast<const TimezoneMixin *>(start_timestamp_type.get()))
                timestamp_type = make_intrusive<DataTypeDateTime64>(timestamp_scale, *timezone);
            else
                timestamp_type = make_intrusive<DataTypeDateTime64>(timestamp_scale);
        }
        else
            timestamp_type = start_timestamp_type;

        if constexpr (with_values)
        {
            const auto & values_type = arguments[3].type;
            if (isHistogramGrid(values_type))
                return TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type);
            auto value_type = removeNullable(typeid_cast<const DataTypeArray &>(*values_type).getNestedType());
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{timestamp_type, value_type}));
        }
        else
        {
            return make_intrusive<DataTypeArray>(timestamp_type);
        }
    }

    /// Whether the values are the histogram grid of `timeSeriesLastToGrid(samples, histograms)`.
    static bool isHistogramGrid(const DataTypePtr & values_type)
    {
        return values_type->equals(*TimeSeriesHistogramsColumns::getHistogramGridType());
    }

    static void checkDataTypes(const ColumnsWithTypeAndName & arguments)
    {
        constexpr size_t expected_num_ars = with_values ? 4 : 3;
        if (arguments.size() != expected_num_ars)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} must be called with {} arguments", name, expected_num_ars);

        const auto & start_timestamp_type = arguments[0].type;
        const auto & end_timestamp_type = arguments[1].type;
        const auto & step_type = arguments[2].type;

        if (!(isDateTimeOrDateTime64(start_timestamp_type) || isUInt32(start_timestamp_type)))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} (start_timestamp) of function {} has wrong type {}, it must be {}",
                            1, name, start_timestamp_type, "DateTime64 or DateTime or UInt32");

        if (!(isDateTimeOrDateTime64(end_timestamp_type) || isUInt32(end_timestamp_type)))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} (end_timestamp) of function {} has wrong type {}, it must be {}",
                            2, name, end_timestamp_type, "DateTime64 or DateTime or UInt32");

        if (!(WhichDataType(step_type).isDecimal32() || WhichDataType(step_type).isDecimal64() || isNativeInteger(step_type)))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} (step) of function {} has wrong type {}, it must be {}",
                            3, name, step_type, "a number");

        if constexpr (with_values)
        {
            const auto & values_type = arguments[3].type;
            if (!isArray(values_type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                                4, name, values_type, "an array of values or a histogram grid");
        }
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        constexpr size_t expected_num_ars = with_values ? 4 : 3;
        chassert(arguments.size() == expected_num_ars);

        const auto & start_timestamp_type = arguments[0].type;
        const auto & end_timestamp_type = arguments[1].type;
        const auto & step_type = arguments[2].type;

        DataTypePtr result_timestamp_type;
        if constexpr (with_values)
            result_timestamp_type = typeid_cast<const DataTypeTuple &>(*typeid_cast<const DataTypeArray &>(*result_type).getNestedType()).getElement(0);
        else
            result_timestamp_type = typeid_cast<const DataTypeArray &>(*result_type).getNestedType();
        UInt32 result_timestamp_scale = isDateTime64(*result_timestamp_type) ? getDecimalScale(*result_timestamp_type) : 0;

        UInt32 start_timestamp_scale = 0;
        if (isDateTime64(*start_timestamp_type))
            start_timestamp_scale = getDecimalScale(*start_timestamp_type);
        chassert(start_timestamp_scale <= result_timestamp_scale);
        Int64 start_timestamp_multiplier = (start_timestamp_scale < result_timestamp_scale) ? DecimalUtils::scaleMultiplier<Int64>(result_timestamp_scale - start_timestamp_scale) : 1;

        UInt32 end_timestamp_scale = 0;
        if (isDateTime64(*end_timestamp_type))
            end_timestamp_scale = getDecimalScale(*end_timestamp_type);
        chassert(end_timestamp_scale <= result_timestamp_scale);
        Int64 end_timestamp_multiplier = (end_timestamp_scale < result_timestamp_scale) ? DecimalUtils::scaleMultiplier<Int64>(result_timestamp_scale - end_timestamp_scale) : 1;

        UInt32 step_scale = 0;
        if (isDecimal(*step_type))
            step_scale = getDecimalScale(*step_type);
        chassert(step_scale <= result_timestamp_scale);
        Int64 step_multiplier = (step_scale < result_timestamp_scale) ? DecimalUtils::scaleMultiplier<Int64>(result_timestamp_scale - step_scale) : 1;

        const auto & start_timestamp_column = *arguments[0].column;
        const auto & end_timestamp_column = *arguments[1].column;
        const auto & step_column = *arguments[2].column;

        /// Only a UInt64 step can exceed the range of Int64 (the timestamp types are narrower).
        bool step_is_uint64 = isUInt64(step_type);

        const IColumn * values_column = nullptr;
        bool values_are_nullable = false;

        if constexpr (with_values)
        {
            const auto & values_type = arguments[3].type;
            values_are_nullable
                = (typeid_cast<const DataTypeArray *>(values_type.get())
                && typeid_cast<const DataTypeArray *>(values_type.get())->getNestedType()->isNullable());
            values_column = arguments[3].column.get();
        }

        if (isDateTime64(result_timestamp_type))
        {
            return doExecute<DateTime64>(start_timestamp_column, start_timestamp_multiplier,
                                         end_timestamp_column, end_timestamp_multiplier,
                                         step_column, step_multiplier, step_is_uint64,
                                         values_column, values_are_nullable,
                                         result_type, input_rows_count);
        }
        else if (isDateTime(result_timestamp_type) || isUInt32(result_timestamp_type))
        {
            return doExecute<UInt32>(start_timestamp_column, start_timestamp_multiplier,
                                     end_timestamp_column, end_timestamp_multiplier,
                                     step_column, step_multiplier, step_is_uint64,
                                     values_column, values_are_nullable,
                                     result_type, input_rows_count);
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal result type {} of function {}, it must be {}",
                            result_type, name, "DateTime64 or DateTime or UInt32");
        }
    }

    template <typename TimestampType>
    NO_SANITIZE_UNSIGNED_OVERFLOW
    ColumnPtr doExecute(const IColumn & start_timestamp_column, Int64 start_timestamp_multiplier,
                               const IColumn & end_timestamp_column, Int64 end_timestamp_multiplier,
                               const IColumn & step_column, Int64 step_multiplier, bool step_is_uint64,
                               const IColumn * values_column, bool values_are_nullable,
                               const DataTypePtr & result_type,
                               size_t num_rows) const
    {
        /// Supplied by getReturnTypeImpl: the stored histogram tuple for the histogram grid, a pair (timestamp, value) otherwise.
        bool values_are_histograms = false;
        if constexpr (with_values)
        {
            const auto & result_tuple_type = typeid_cast<const DataTypeTuple &>(*typeid_cast<const DataTypeArray &>(*result_type).getNestedType());
            values_are_histograms = (result_tuple_type.getElements().size() == TimeSeriesHistogramsColumns::getPayloadElements().size() + 1);
        }

        const IColumn * values = nullptr;
        std::optional<IColumn::OffsetsView> values_offsets;
        std::optional<NullMapView> null_map;

        if constexpr (with_values)
        {
            const auto * array_column = checkAndGetColumn<ColumnArray>(values_column);
            if (!array_column || (values_are_nullable && !checkColumn<ColumnNullable>(array_column->getData())))
            {
                auto full_column = values_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
                if (full_column.get() != values_column)
                {
                    return doExecute<TimestampType>(start_timestamp_column, start_timestamp_multiplier,
                                                    end_timestamp_column, end_timestamp_multiplier,
                                                    step_column, step_multiplier, step_is_uint64,
                                                    full_column.get(), values_are_nullable,
                                                    result_type, num_rows);
                }
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                                "Illegal column {} of argument #{} of function {}, it must be {}",
                                values_column->getName(), 1, name, "Array(Nullable(Float64)) or Array(Float64)");
            }
            values_offsets = array_column->getOffsets();
            values = &array_column->getData();
            /// A histogram grid is an array of nullable payload tuples too, so its histograms are copied like values.
            if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(values))
            {
                null_map = nullable_column->tryGetNullMapData();
                values = &nullable_column->getNestedColumn();
            }
        }

        DataTypePtr result_timestamp_type;
        DataTypePtr result_value_type;
        if constexpr (with_values)
        {
            const auto & result_tuple_type = typeid_cast<const DataTypeTuple &>(*typeid_cast<const DataTypeArray &>(*result_type).getNestedType());
            result_timestamp_type = result_tuple_type.getElement(0);
            /// The stored histogram tuple is flat, so its element after the timestamp is `is_float`, not the payload: the payload is
            /// accumulated as one tuple, the nested column of the grid, and spread into the result at the end.
            result_value_type = values_are_histograms ? TimeSeriesHistogramsColumns::getPayloadTupleType() : result_tuple_type.getElement(1);
        }
        else
        {
            result_timestamp_type = typeid_cast<const DataTypeArray &>(*result_type).getNestedType();
        }

        auto res_timestamps = result_timestamp_type->createColumn();

        MutableColumnPtr res_values;
        if constexpr (with_values)
        {
            res_values = result_value_type->createColumn();
            res_values->reserve(values->size());
            res_timestamps->reserve(values->size());
        }

        auto res_offsets = ColumnArray::ColumnOffsets::create();
        res_offsets->reserve(num_rows);
        size_t total_points = 0;

        for (size_t i = 0; i != num_rows; ++i)
        {
            /// Timestamps are calculated in Int64: they can be negative (before 1970).
            Int64 start_timestamp = 0;
            if (common::mulOverflow(start_timestamp_column.getInt(i), start_timestamp_multiplier, start_timestamp))
                throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow in function {}", name);

            Int64 end_timestamp = 0;
            if (common::mulOverflow(end_timestamp_column.getInt(i), end_timestamp_multiplier, end_timestamp))
                throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow in function {}", name);

            /// The step is calculated in UInt64: a UInt64 step can be greater than the maximum of Int64.
            /// A negative step is replaced with zero here and rejected below like a zero step.
            UInt64 step = 0;
            if (step_is_uint64)
            {
                step = step_column.getUInt(i);
            }
            else
            {
                Int64 step_value = step_column.getInt(i);
                step = (step_value > 0) ? static_cast<UInt64>(step_value) : 0;
            }

            /// A positive step which overflows UInt64 after rescaling to the result scale is greater
            /// than any possible duration (the duration always fits in UInt64), so in that case
            /// the grid consists of the start timestamp only.
            bool step_is_greater_than_any_duration =
                common::mulOverflow(step, static_cast<UInt64>(step_multiplier), step);

            if (end_timestamp < start_timestamp)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "End timestamp is less than start timestamp");

            size_t num_steps = 1;
            if (start_timestamp != end_timestamp && !step_is_greater_than_any_duration)
            {
                if (step == 0)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Step should be greater than zero");

                /// The duration can be greater than the maximum of Int64, but it always fits in UInt64
                /// because `end_timestamp >= start_timestamp`.
                UInt64 duration = static_cast<UInt64>(end_timestamp) - static_cast<UInt64>(start_timestamp);

                UInt64 num_points = 0;
                if (common::addOverflow(duration / step, static_cast<UInt64>(1), num_points))
                    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow in function {}", name);

                num_steps = static_cast<size_t>(num_points);
            }

            size_t values_base_offset = 0;
            bool row_is_empty = false;
            bool row_has_no_nulls = true;
            /// The number of array elements this row appends: `timeSeriesFromGrid` skips the NULL values.
            size_t row_points = num_steps;
            if constexpr (with_values)
            {
                values_base_offset = (*values_offsets)[static_cast<ssize_t>(i) - 1];
                size_t num_values = (*values_offsets)[i] - values_base_offset;
                /// An empty array stands for a series without a sample of its kind at any grid point, as `timeSeriesLastToGrid(samples, histograms)`
                /// writes it (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS in SQLQueryPiece.h).
                row_is_empty = (num_values == 0);
                if (row_is_empty)
                    row_points = 0;
                else if (num_values != num_steps)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Number of values ({}) doesn't match number of steps ({})", num_values, num_steps);

                row_has_no_nulls = row_is_empty || !null_map
                    || memoryIsZero(null_map->data(), values_base_offset, values_base_offset + num_steps);
                if (!row_has_no_nulls)
                    row_points = num_steps - countBytesInFilter(null_map->data() + values_base_offset, 0, num_steps);
            }

            /// Bounded like `range`: the sum over the block of the array sizes, checked for overflow.
            const size_t points_before = total_points;
            total_points += row_points;
            if (total_points < points_before)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "A call to function {} overflows, investigate the values of arguments you are passing", name);
            if (total_points > max_elements)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "A call to function {} would produce {} array elements, which is greater than the allowed maximum of {} "
                    "(setting 'function_range_max_elements_in_block')",
                    name, total_points, max_elements);

            if constexpr (with_values)
            {
                if (row_is_empty)
                {
                    res_offsets->insert(res_timestamps->size());
                    continue;
                }

                if (row_has_no_nulls)
                {
                    res_values->insertRangeFrom(*values, values_base_offset, num_steps);
                    for (size_t j = 0; j != num_steps; ++j)
                    {
                        TimestampType timestamp = static_cast<TimestampType>(static_cast<Int64>(static_cast<UInt64>(start_timestamp) + j * step));
                        res_timestamps->insert(timestamp);
                    }

                    res_offsets->insert(res_timestamps->size());
                    continue;
                }
            }

            for (size_t j = 0; j != num_steps; ++j)
            {
                size_t offset = 0;
                if constexpr (with_values)
                {
                    offset = j + values_base_offset;
                    if (null_map && (*null_map)[offset])
                        continue;
                }
                /// `j * step` can be greater than the maximum of Int64 when the duration is,
                /// but the sum is between `start_timestamp` and `end_timestamp`, so it fits in Int64.
                TimestampType timestamp = static_cast<TimestampType>(static_cast<Int64>(static_cast<UInt64>(start_timestamp) + j * step));
                res_timestamps->insert(timestamp);
                if constexpr (with_values)
                    res_values->insertFrom(*values, offset);
            }

            res_offsets->insert(res_timestamps->size());
        }

        if constexpr (with_values)
        {
            if (values_are_histograms)
            {
                /// The stored tuple is flat: every element at its position of the registry (see TimeSeriesHistogramsColumns::getTuplePosition).
                /// The payload columns are moved out of the accumulated tuple, which keeps no other reference to them, so `mutate` doesn't
                /// clone them.
                auto & payload_tuple = assert_cast<ColumnTuple &>(*res_values);
                MutableColumns stored_columns(TimeSeriesHistogramsColumns::getPayloadElements().size() + 1);
                stored_columns[TimeSeriesHistogramsColumns::getTimestampPosition()] = std::move(res_timestamps);
                for (const auto element : TimeSeriesHistogramsColumns::getPayloadElements())
                    stored_columns[TimeSeriesHistogramsColumns::getTuplePosition(element)]
                        = IColumn::mutate(std::move(payload_tuple.getColumnPtr(static_cast<size_t>(element))));
                return ColumnArray::create(ColumnTuple::create(std::move(stored_columns)), std::move(res_offsets));
            }
            return ColumnArray::create(ColumnTuple::create(Columns{std::move(res_timestamps), std::move(res_values)}), std::move(res_offsets));
        }
        else
            return ColumnArray::create(std::move(res_timestamps), std::move(res_offsets));
    }
};


REGISTER_FUNCTION(TimeSeriesRange)
{
    FunctionDocumentation::Description description = R"(
Generates a range of timestamps [start_timestamp, start_timestamp + step, start_timestamp + 2 * step, ..., end_timestamp].

If `start_timestamp` is equal to `end_timestamp`, the function returns a 1-element array containing `[start_timestamp]`.

Function `timeSeriesRange()` is similar to function [range](/reference/functions/regular-functions/array-functions#range).
)";
    FunctionDocumentation::Syntax syntax = "timeSeriesRange(start_timestamp, end_timestamp, step)";
    FunctionDocumentation::Arguments arguments = {{"start_timestamp", "Start of the range.", {"DateTime64", "DateTime", "UInt32"}},
                                                  {"end_timestamp", "End of the range.", {"DateTime64", "DateTime", "UInt32"}},
                                                  {"step", "Step of the range in seconds", {"UInt32/64", "Decimal32/64"}}};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a range of timestamps.", {"Array(DateTime64)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT timeSeriesRange('2025-06-01 00:00:00'::DateTime64(3), '2025-06-01 00:01:00'::DateTime64(3), 30)
        )",
        R"(
┌─timeSeriesRange(CAST('2025-06-01 00:00:00', 'DateTime64(3)'), CAST('2025-06-01 00:01:00', 'DateTime64(3)'), 30)─┐
│ ['2025-06-01 00:00:00.000','2025-06-01 00:00:30.000','2025-06-01 00:01:00.000']                                 │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesRange<false>>(documentation);
}

REGISTER_FUNCTION(TimeSeriesFromGrid)
{
    FunctionDocumentation::Description description = R"(
Converts an array of values `[x1, x2, x3, ...]` to an array of tuples
`[(start_timestamp, x1), (start_timestamp + step, x2), (start_timestamp + 2 * step, x3), ...]`.

The current timestamp is increased by `step` until it becomes greater than `end_timestamp`
If the number of the values doesn't match the number of the timestamps, the function throws an exception.

NULL values in `[x1, x2, x3, ...]` are skipped but the current timestamp is still incremented.
For example, for `[value1, NULL, x2]` the function returns `[(start_timestamp, x1), (start_timestamp + 2 * step, x2)]`.
An empty array of values stands for a series without a value at any point of the grid and gives an empty array.

`values` can also be a histogram grid: the element `histograms` of the result of the aggregate function
`timeSeriesLastToGrid(samples, histograms)`, an array with one element per grid point, NULL or the payload of the native histogram
at the point. Then the function returns the histograms of the grid as the `histograms` column of a `TimeSeries` table stores them:
tuples of the timestamp of the point and the payload.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesFromGrid(start_timestamp, end_timestamp, step, values)";
    FunctionDocumentation::Arguments arguments = {
        {"start_timestamp", "Start of the grid.", {"DateTime64", "DateTime", "UInt32"}},
        {"end_timestamp", "End of the grid.", {"DateTime64", "DateTime", "UInt32"}},
        {"step", "Step of the grid in seconds", {"Decimal64", "Decimal32", "UInt32/64"}},
        {"values", "Array of values, or a histogram grid `Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))` as returned by `timeSeriesLastToGrid(samples, histograms)`.", {"Array(Float*)", "Array(Nullable(Float*))", "Array(Nullable(Tuple(...)))"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns values from the source array of values combined with timestamps on a regular time grid described by `start_timestamp` and `step`. For a histogram grid, returns its histograms with the timestamps of their grid points, as the `histograms` column of a `TimeSeries` table stores them.", {"Array(Tuple(DateTime64, Float64))", "Array(Tuple(timestamp DateTime64, is_float Bool, ...))"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT timeSeriesFromGrid('2025-06-01 00:00:00'::DateTime64(3), '2025-06-01 00:01:30.000'::DateTime64(3), 30, [10, 20, NULL, 30]) AS result;
        )",
        R"(
┌─result─────────────────────────────────────────────────────────────────────────────────────────┐
│ [('2025-06-01 00:00:00.000',10),('2025-06-01 00:00:30.000',20),('2025-06-01 00:01:30.000',30)] │
└────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesRange<true>>(documentation);
}

}

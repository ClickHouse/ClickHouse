#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/// Function timeSeriesRemoveStaleMarkers(samples) removes from arrays of (timestamp, value) samples the samples whose value has
/// exactly the bits `PROMETHEUS_STALE_MARKER_BITS`. Other values, other NaNs included, are kept.
/// If there is no stale marker, the argument column is returned as it is.
class FunctionTimeSeriesRemoveStaleMarkers final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesRemoveStaleMarkers";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTimeSeriesRemoveStaleMarkers>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isDeterministic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto & samples_type = arguments[0].type;
        const auto * array_type = typeid_cast<const DataTypeArray *>(samples_type.get());
        const auto * tuple_type = array_type ? typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()) : nullptr;
        if (!tuple_type || (tuple_type->getElements().size() != 2))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #1 (samples) of function {} has wrong type {}, it must be Array(Tuple(timestamp, value))",
                name, samples_type->getName());

        WhichDataType value_which{tuple_type->getElement(1)};
        if (!(value_which.isFloat64() || value_which.isFloat32()))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #1 (samples) of function {} has wrong type {}, the type of the values must be Float64 or Float32",
                name, samples_type->getName());

        /// The argument can be the `samples` column of a samples table, of type
        /// `SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp_type, value_type)))`: the result is the array without the wrapper.
        if (tuple_type->hasExplicitNames())
            return std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(tuple_type->getElements(), tuple_type->getElementNames()));
        return std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(tuple_type->getElements()));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const override
    {
        const ColumnPtr & samples_column_ptr = arguments[0].column;
        const auto * samples_column = checkAndGetColumn<ColumnArray>(samples_column_ptr.get());
        const auto * tuples_column = samples_column ? checkAndGetColumn<ColumnTuple>(&samples_column->getData()) : nullptr;
        if (!tuples_column || (tuples_column->tupleSize() != 2))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #1 (samples) of function {} must be an array of tuples (timestamp, value), got {}",
                name, samples_column_ptr->getName());

        const IColumn & values_column_untyped = tuples_column->getColumn(1);

        /// A Float32 can't hold the bits of the stale marker.
        if (checkAndGetColumn<ColumnFloat32>(&values_column_untyped))
            return samples_column_ptr;

        const auto * values_column = checkAndGetColumn<ColumnFloat64>(&values_column_untyped);
        if (!values_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #1 (samples) of function {} must have values of type Float64 or Float32, got {}",
                name, values_column_untyped.getName());

        const auto & values = values_column->getData();
        const size_t num_values = values.size();

        /// A loop without branches, which the compiler vectorizes.
        UInt8 has_stale_markers = 0;
        for (size_t i = 0; i < num_values; ++i)
            has_stale_markers |= isPrometheusStaleMarker(values[i]);

        if (!has_stale_markers)
            return samples_column_ptr;

        IColumn::Filter filter(num_values);
        for (size_t i = 0; i < num_values; ++i)
            filter[i] = !isPrometheusStaleMarker(values[i]);

        const auto & offsets = samples_column->getOffsets();
        auto res_offsets = ColumnArray::ColumnOffsets::create(offsets.size());
        auto & res_offsets_data = res_offsets->getData();

        size_t pos = 0;
        size_t res_size = 0;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            for (; pos < offsets[row]; ++pos)
                res_size += filter[pos];
            res_offsets_data[row] = res_size;
        }

        return ColumnArray::create(samples_column->getData().filter(filter, res_size), std::move(res_offsets));
    }
};

}

REGISTER_FUNCTION(TimeSeriesRemoveStaleMarkers)
{
    FunctionDocumentation::Description description = R"(
Removes the Prometheus stale markers from an array of samples of a time series.

A stale marker is the NaN with the bits `0x7ff0000000000002` which Prometheus stores as the value of a sample to mark the end of a time series.
The function removes the samples whose value has exactly these bits. Other values, including other NaNs, are kept.

The samples are passed as an array of `(timestamp, value)` tuples: for example the `samples` column of the samples table of a `TimeSeries` table
or a result of the aggregate function `timeSeriesGroupArray`. A `Float32` value can't hold the bits of the stale marker, so an array of `Float32`
values is returned as it is.

<Note>
This function is in private preview, enable it by setting `enable_time_series_table = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesRemoveStaleMarkers(samples)";
    FunctionDocumentation::Arguments arguments = {
        {"samples", "Samples of a time series as `(timestamp, value)` tuples.", {"Array(Tuple(T, Float64))", "Array(Tuple(T, Float32))"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the samples without the stale markers, in the same order and with the same array type as `samples`.", {"Array(Tuple(T, Float64))", "Array(Tuple(T, Float32))"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT timeSeriesRemoveStaleMarkers([(100, 1.), (110, reinterpretAsFloat64(toUInt64(9218868437227405314))), (120, nan), (130, 4.)]::Array(Tuple(UInt32, Float64))) AS result
        )",
        R"(
┌─result──────────────────────┐
│ [(100,1),(120,nan),(130,4)] │
└─────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesRemoveStaleMarkers>(documentation);
}

}

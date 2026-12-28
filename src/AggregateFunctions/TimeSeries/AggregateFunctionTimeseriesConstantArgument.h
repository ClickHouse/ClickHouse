#pragma once

#include <cstddef>
#include <string_view>

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType_fwd.h>


namespace DB
{

class IColumn;
class ReadBuffer;
class WriteBuffer;

/// An argument of a time series aggregate function that is the same in every row, unlike the samples: a number for the
/// whole grid or an array with one number per grid point. It is captured from the first added row and must be the same
/// in every other row.
/// It is named constant because it does not change from row to row, like a constant column, although its column is not
/// necessarily a `ColumnConst` and its value may differ between grid points.
class AggregateFunctionTimeseriesConstantArgument
{
public:
    /// The names used in the error messages.
    struct ArgumentName
    {
        std::string_view function_name;
        std::string_view argument_name;
    };

    /// Throws `ILLEGAL_TYPE_OF_ARGUMENT` unless `type` is a native number or an array of native numbers.
    static void checkType(ArgumentName name, const DataTypePtr & type);

    /// Captures the argument from the rows `[row_begin, row_end)` of `column` if nothing has been captured yet, and throws
    /// if a row carries another value. `flags` and `flag_value_to_include` select the rows, as in `addExtraArguments`.
    void captureOrCheck(ArgumentName name, size_t grid_size, size_t row_begin, size_t row_end, const IColumn & column, const UInt8 * flags, bool flag_value_to_include);

    void merge(ArgumentName name, const AggregateFunctionTimeseriesConstantArgument & other);

    void serialize(WriteBuffer & buf) const;
    void deserialize(ArgumentName name, ReadBuffer & buf, size_t grid_size);

    /// The value at grid point `grid_index`, or 0 if no row has been added.
    [[nodiscard]] Float64 at(size_t grid_index) const;

    /// Whether two values of the argument are the same. NaN is the same as NaN.
    [[nodiscard]] static bool sameValue(Float64 lhs, Float64 rhs);

private:
    /// One value if the argument is the same at every grid point, `grid_size` values otherwise. Empty until a row is added.
    VectorWithMemoryTracking<Float64> values;
};

}

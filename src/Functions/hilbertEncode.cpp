#include <cmath>
#include <optional>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/hilbertEncode2DLUT.h>
#include <Common/assert_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}


class FunctionHilbertEncode final : public FunctionSpaceFillingCurveEncode
{
public:
    static constexpr auto name = "hilbertEncode";
    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionHilbertEncode>();
    }

    [[nodiscard]] String getName() const override { return name; }

    /// `hilbertEncode` only implements the one- and two-dimensional curves; `executeImpl` below
    /// rejects anything wider. Declare that limit so the call is rejected during analysis.
    [[nodiscard]] size_t getMaxDimensions() const override { return 2; }

    /// Besides unsigned integers, `hilbertEncode` takes two floating-point coordinates and an optional
    /// constant bounding box `(xmin, ymin, xmax, ymax)`. Each coordinate is scaled to `UInt32` within the box.
    [[nodiscard]] String getSignatureString() const override
    {
        return FunctionSpaceFillingCurveEncode::getSignatureString()
            + " OR (NativeFloat, NativeFloat) -> UInt64"
            + " OR (NativeFloat, NativeFloat, const Tuple(NativeNumber, NativeNumber, NativeNumber, NativeNumber)) -> UInt64";
    }

    /// The dimension check of the base class counts the bounding box as a third dimension, so skip it for the
    /// floating-point forms. With more arguments the call goes to the base class, which rejects it as before.
    static bool isFloatForm(const DataTypes & arguments)
    {
        return (arguments.size() == 2 || arguments.size() == 3) && WhichDataType(arguments[0]).isNativeFloat();
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (isFloatForm(arguments))
            return IFunction::getReturnTypeImpl(arguments);
        return FunctionSpaceFillingCurveEncode::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & argument : arguments)
            types.push_back(argument.type);
        if (!isFloatForm(types))
            return FunctionSpaceFillingCurveEncode::getReturnTypeImpl(arguments);

        auto result = IFunction::getReturnTypeImpl(arguments);
        /// Reject an invalid box during analysis, also when there are no rows to execute the function on.
        if (arguments.size() == 3 && arguments[2].column)
            readBoundingBox(arguments);
        return result;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return ColumnUInt64::create();

        if (WhichDataType(arguments[0].type).isNativeFloat())
            return executeFloat(arguments, input_rows_count);

        size_t num_dimensions = arguments.size();
        size_t vector_start_index = 0;
        auto mask = extractRangeMask(arguments);
        if (mask)
        {
            num_dimensions = mask.tupleSize();
            vector_start_index = 1;
            const size_t rows_to_check = mask.is_const ? 1 : input_rows_count;
            for (size_t row = 0; row < rows_to_check; ++row)
            {
                for (size_t i = 0; i < num_dimensions; ++i)
                {
                    auto ratio = mask.read(i, row);
                    if (ratio > 32)
                        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                                        "Illegal argument {} of function {}, should be a number in range 0-32",
                                        arguments[0].column->getName(), getName());
                }
            }
        }

        auto col_res = ColumnUInt64::create();
        ColumnUInt64::Container & vec_res = col_res->getData();
        vec_res.resize(input_rows_count);

        const auto expand = [&mask](const size_t row, const UInt64 value, const UInt8 column_num) -> UInt64
        {
            if (mask)
                return value << mask.read(column_num, row);
            return value;
        };

        const auto span0 = makeUIntColumnSpan(*arguments[0 + vector_start_index].column);
        if (num_dimensions == 1)
        {
            span0.withReader([&](auto read0)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    vec_res[i] = expand(i, read0(i), 0);
                }
            });
            return col_res;
        }

        const auto span1 = makeUIntColumnSpan(*arguments[1 + vector_start_index].column);
        if (num_dimensions == 2)
        {
            span0.withReader([&](auto read0)
            {
                span1.withReader([&](auto read1)
                {
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        vec_res[i] = FunctionHilbertEncode2DWIthLookupTableImpl<3>::encode(
                            expand(i, read0(i), 0),
                            expand(i, read1(i), 1));
                    }
                });
            });
            return col_res;
        }

        throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                        "Illegal number of UInt arguments of function {}: should be not more than 2 dimensions",
                        getName());
    }

private:
    static constexpr Float64 max_uint32 = 4294967295.0;

    /// Calls `f` with a reader of the rows of a `Float32` or `Float64` column that returns `Float64`.
    template <typename F>
    static void withFloatReader(const IColumn & column, F && f)
    {
        if (const auto * column_float64 = checkAndGetColumn<ColumnFloat64>(&column))
            f([values = column_float64->getData().data()](size_t row) -> Float64 { return values[row]; });
        else if (const auto * column_float32 = checkAndGetColumn<ColumnFloat32>(&column))
            f([values = column_float32->getData().data()](size_t row) -> Float64 { return values[row]; });
        else
            f([&column](size_t row) -> Float64 { return column.getFloat64(row); });
    }

    /// Scales `value` from `[min, max]` to `[0, 4294967295]`. A value outside the box is clamped to its edge,
    /// and `NaN` goes to the low edge. The function does not throw for any value: it also runs on the values
    /// under the NULLs of a `Nullable` argument and inside the branches of `if`, which can be `NaN`.
    /// The arithmetic is the same as in `toUInt32((value - min) / (max - min) * 4294967295)`, so for a value
    /// inside the box the result is the same as that of the manual conversion.
    static UInt64 scaleToUInt32(Float64 value, Float64 min, Float64 max)
    {
        const Float64 scaled = (value - min) / (max - min) * max_uint32;
        if (!(scaled > 0))
            return 0;
        if (scaled >= max_uint32)
            return static_cast<UInt64>(max_uint32);
        return static_cast<UInt64>(scaled);
    }

    struct BoundingBox
    {
        /// Longitude and latitude of the whole world.
        Float64 x_min = -180;
        Float64 y_min = -90;
        Float64 x_max = 180;
        Float64 y_max = 90;
    };

    BoundingBox readBoundingBox(const ColumnsWithTypeAndName & arguments) const
    {
        BoundingBox res;
        if (arguments.size() != 3)
            return res;

        /// The signature requires a constant box. When all arguments are constant, it is passed as a full column.
        const IColumn * box_column = arguments[2].column.get();
        if (const auto * box_const = checkAndGetColumn<ColumnConst>(box_column))
            box_column = &box_const->getDataColumn();
        const auto & box = assert_cast<const ColumnTuple &>(*box_column);
        res.x_min = box.getColumn(0).getFloat64(0);
        res.y_min = box.getColumn(1).getFloat64(0);
        res.x_max = box.getColumn(2).getFloat64(0);
        res.y_max = box.getColumn(3).getFloat64(0);

        /// The width and the height must be finite too: `(-1e308, 0, 1e308, 1)` has finite corners but an infinite width.
        if (!(res.x_min < res.x_max) || !(res.y_min < res.y_max)
            || !std::isfinite(res.x_max - res.x_min) || !std::isfinite(res.y_max - res.y_min))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The bounding box (xmin, ymin, xmax, ymax) of function {} must have xmin < xmax, ymin < ymax "
                            "and a finite width and height, got ({}, {}, {}, {})",
                            getName(), res.x_min, res.y_min, res.x_max, res.y_max);
        return res;
    }

    ColumnPtr executeFloat(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        const auto [x_min, y_min, x_max, y_max] = readBoundingBox(arguments);

        auto col_res = ColumnUInt64::create(input_rows_count);
        ColumnUInt64::Container & vec_res = col_res->getData();

        withFloatReader(*arguments[0].column, [&](auto read_x)
        {
            withFloatReader(*arguments[1].column, [&](auto read_y)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_res[i] = FunctionHilbertEncode2DWIthLookupTableImpl<3>::encode(
                        scaleToUInt32(read_x(i), x_min, x_max),
                        scaleToUInt32(read_y(i), y_min, y_max));
            });
        });
        return col_res;
    }
};


REGISTER_FUNCTION(HilbertEncode)
{
    FunctionDocumentation::Description description = R"(
Calculates code for Hilbert Curve for a list of unsigned integers, or for two floating-point coordinates.

The function has three modes of operation:
- **Simple**
- **Expanded**
- **Floating-point coordinates**

**Simple mode**

Accepts up to 2 unsigned integers as arguments and produces a UInt64 code.

**Expanded mode**

Accepts a range mask ([Tuple](/reference/data-types/tuple)) as the
first argument and up to 2 [unsigned integers](/reference/data-types/int-uint)
as other arguments.

Each number in the mask configures the number of bits by which the corresponding
argument will be shifted left, effectively scaling the argument within its range.

**Floating-point coordinates**

Accepts two [Float32 or Float64](/reference/data-types/float) coordinates and an optional
constant bounding box `(xmin, ymin, xmax, ymax)`. The default box is the whole world in
longitude and latitude: `(-180, -90, 180, 90)`. Each coordinate is scaled to a `UInt32`
within the box, the same as `toUInt32((x - xmin) / (xmax - xmin) * 4294967295)`, and the
two values are encoded as in the simple mode. A coordinate outside the box is clamped to
its edge, and a `NaN` coordinate goes to the low edge of the box.

This is useful to sort geographic data by a Hilbert key, so that nearby points are stored together.
Unlike for unsigned integer arguments, the primary key analysis does not use the curve to skip
data by the ranges of floating-point coordinates.
    )";
    FunctionDocumentation::Syntax syntax = R"(
-- Simplified mode
hilbertEncode(args)

-- Expanded mode
hilbertEncode(range_mask, args)

-- Floating-point coordinates
hilbertEncode(x, y[, (xmin, ymin, xmax, ymax)])
)";
    FunctionDocumentation::Arguments arguments = {
        {"args", "Up to two `UInt` values or columns of type `UInt`.", {"UInt8/16/32/64"}},
        {"range_mask", "For the expanded mode, up to two `UInt` values or columns of type `UInt`.", {"UInt8/16/32/64"}},
        {"x, y", "For the floating-point mode, two coordinates, for example longitude and latitude.", {"Float32/64"}},
        {"(xmin, ymin, xmax, ymax)", "For the floating-point mode, an optional constant bounding box. Default: `(-180, -90, 180, 90)`.", {"Tuple(Number, Number, Number, Number)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a `UInt64` code.", {"UInt64"}};
    FunctionDocumentation::Examples examples = {
        {"Simple mode", "SELECT hilbertEncode(3, 4)", "31"},
        {
            "Expanded mode",
            R"(
-- Range expansion can be beneficial when you need a similar distribution for
-- arguments with wildly different ranges (or cardinality).
-- For example: 'IP Address' (0...FFFFFFFF) and 'Country code' (0...FF).
-- Note: tuple size must be equal to the number of the other arguments.
SELECT hilbertEncode((10, 6), 1024, 16)
            )",
            R"(
4031541586602
            )"
        },
        {
            "Single argument",
            R"(
-- For a single argument without a tuple, the function returns the argument
-- itself as the Hilbert index, since no dimensional mapping is needed.
SELECT hilbertEncode(1)
            )",
            "1"
        },
        {
            "Expanded single argument",
            R"(
-- If a single argument is provided with a tuple specifying bit shifts, the function
-- shifts the argument left by the specified number of bits.
SELECT hilbertEncode(tuple(2), 128)
            )",
            "512"
        },
        {
            "Floating-point coordinates",
            R"(
-- Longitude and latitude, within the default bounding box of the whole world.
SELECT hilbertEncode(-0.1276, 51.5072) = hilbertEncode(
    toUInt32((-0.1276 + 180) / 360 * 4294967295),
    toUInt32((51.5072 + 90) / 180 * 4294967295))
            )",
            "1"
        },
        {
            "Column usage",
             R"(
-- First create the table and insert some data
CREATE TABLE hilbert_numbers(
    n1 UInt32,
    n2 UInt32
)
ENGINE=MergeTree()
ORDER BY n1;
insert into hilbert_numbers (*) values(1, 2);

-- Use column names instead of constants as function arguments
SELECT hilbertEncode(n1, n2) FROM hilbert_numbers;
             )",
             "13"
            }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {24, 6};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionHilbertEncode>(documentation);
}

}

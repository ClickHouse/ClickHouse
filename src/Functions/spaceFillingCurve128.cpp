#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionSpaceFillingCurve.h>
#include <Functions/IFunction.h>
#include <Functions/hilbertDecode2DLUT.h>
#include <Functions/hilbertEncode2DLUT.h>
#include <Common/assert_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Moves bit `i` of the low 32 bits of `v` to bit `2 * i`.
UInt64 spreadBits(UInt64 v)
{
    v &= 0x00000000FFFFFFFFULL;
    v = (v | (v << 16)) & 0x0000FFFF0000FFFFULL;
    v = (v | (v << 8)) & 0x00FF00FF00FF00FFULL;
    v = (v | (v << 4)) & 0x0F0F0F0F0F0F0F0FULL;
    v = (v | (v << 2)) & 0x3333333333333333ULL;
    v = (v | (v << 1)) & 0x5555555555555555ULL;
    return v;
}

/// Moves bit `2 * i` of `v` to bit `i`. The inverse of `spreadBits`.
UInt64 compactBits(UInt64 v)
{
    v &= 0x5555555555555555ULL;
    v = (v | (v >> 1)) & 0x3333333333333333ULL;
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FULL;
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FFULL;
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFFULL;
    v = (v | (v >> 16)) & 0x00000000FFFFFFFFULL;
    return v;
}

/// The bits of `x` go to the even bits of the result, as in `mortonEncode`.
UInt128 mortonEncode2D128(UInt64 x, UInt64 y)
{
    const UInt64 low = spreadBits(x) | (spreadBits(y) << 1);
    const UInt64 high = spreadBits(x >> 32) | (spreadBits(y >> 32) << 1);
    return (UInt128{high} << 64) | UInt128{low};
}

std::tuple<UInt64, UInt64> mortonDecode2D128(UInt128 code)
{
    const auto low = static_cast<UInt64>(code);
    const auto high = static_cast<UInt64>(code >> 64);
    return {compactBits(low) | (compactBits(high) << 32), compactBits(low >> 1) | (compactBits(high >> 1) << 32)};
}

enum class Curve : uint8_t
{
    Morton,
    Hilbert,
};

/// Fills `coordinates` with the 64-bit coordinates of the values in `column`, as `isSpaceFillingCurve128Argument`
/// describes.
void fillCoordinates(const IColumn & column, const IDataType & type, size_t rows, PaddedPODArray<UInt64> & coordinates)
{
    coordinates.resize(rows);

    auto fill = [&]<typename ColumnType>()
    {
        const auto & data = assert_cast<const ColumnType &>(column).getData();
        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (std::is_same_v<ColumnType, ColumnDateTime64>)
                coordinates[i] = static_cast<UInt64>(data[i].value) ^ SPACE_FILLING_CURVE_128_SIGN_BIT;
            else if constexpr (std::is_signed_v<typename ColumnType::ValueType>)
                coordinates[i] = static_cast<UInt64>(static_cast<Int64>(data[i])) ^ SPACE_FILLING_CURVE_128_SIGN_BIT;
            else
                coordinates[i] = data[i];
        }
    };

    switch (WhichDataType(type).idx)
    {
        case TypeIndex::UInt8: fill.template operator()<ColumnUInt8>(); return;
        case TypeIndex::UInt16: fill.template operator()<ColumnUInt16>(); return;
        case TypeIndex::UInt32: fill.template operator()<ColumnUInt32>(); return;
        case TypeIndex::UInt64: fill.template operator()<ColumnUInt64>(); return;
        case TypeIndex::Int8: fill.template operator()<ColumnInt8>(); return;
        case TypeIndex::Int16: fill.template operator()<ColumnInt16>(); return;
        case TypeIndex::Int32: fill.template operator()<ColumnInt32>(); return;
        case TypeIndex::Int64: fill.template operator()<ColumnInt64>(); return;
        case TypeIndex::Date: fill.template operator()<ColumnDate>(); return;
        case TypeIndex::Date32: fill.template operator()<ColumnDate32>(); return;
        case TypeIndex::DateTime: fill.template operator()<ColumnDateTime>(); return;
        case TypeIndex::DateTime64: fill.template operator()<ColumnDateTime64>(); return;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type {} of a 128-bit space-filling curve argument", type.getName());
    }
}

template <Curve curve>
class FunctionSpaceFillingCurveEncode128 final : public IFunction
{
public:
    static constexpr auto name = curve == Curve::Morton ? "mortonEncode128" : "hilbertEncode128";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSpaceFillingCurveEncode128>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        for (const auto & argument : arguments)
            if (!isSpaceFillingCurve128Argument(*argument))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument of function {}, should be an integer of up to 64 bits, Date, Date32, DateTime or DateTime64",
                    argument->getName(), getName());
        return std::make_shared<DataTypeUInt128>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        PaddedPODArray<UInt64> x;
        PaddedPODArray<UInt64> y;
        /// One argument can be a `ColumnConst` if the other one isn't constant.
        fillCoordinates(*arguments[0].column->convertToFullColumnIfConst(), *arguments[0].type, input_rows_count, x);
        fillCoordinates(*arguments[1].column->convertToFullColumnIfConst(), *arguments[1].type, input_rows_count, y);

        auto col_res = ColumnUInt128::create(input_rows_count);
        auto & res = col_res->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if constexpr (curve == Curve::Morton)
                res[i] = mortonEncode2D128(x[i], y[i]);
            else
                res[i] = FunctionHilbertEncode2DWIthLookupTableImpl<3, UInt128>::encode(x[i], y[i]);
        }
        return col_res;
    }
};

template <Curve curve>
class FunctionSpaceFillingCurveDecode128 final : public IFunction
{
public:
    static constexpr auto name = curve == Curve::Morton ? "mortonDecode128" : "hilbertDecode128";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSpaceFillingCurveDecode128>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        WhichDataType which(arguments[0]);
        if (!which.isNativeUInt() && !which.isUInt128())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}, should be UInt128 or a native UInt",
                arguments[0]->getName(), getName());
        auto coordinate = std::make_shared<DataTypeUInt64>();
        return std::make_shared<DataTypeTuple>(DataTypes{coordinate, coordinate});
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const IColumn & col_code = *arguments[0].column;
        const auto * col_code_128 = typeid_cast<const ColumnUInt128 *>(&col_code);

        auto col_x = ColumnUInt64::create(input_rows_count);
        auto col_y = ColumnUInt64::create(input_rows_count);
        auto & x = col_x->getData();
        auto & y = col_y->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const UInt128 code = col_code_128 ? col_code_128->getData()[i] : UInt128{col_code.getUInt(i)};
            if constexpr (curve == Curve::Morton)
                std::tie(x[i], y[i]) = mortonDecode2D128(code);
            else
                std::tie(x[i], y[i]) = FunctionHilbertDecode2DWIthLookupTableImpl<3, UInt128>::decode(code);
        }
        return ColumnTuple::create(Columns{std::move(col_x), std::move(col_y)});
    }
};

}

REGISTER_FUNCTION(SpaceFillingCurve128)
{
    const FunctionDocumentation::Arguments encode_arguments = {
        {"x", "The first coordinate.", {"(U)Int8/16/32/64", "Date", "Date32", "DateTime", "DateTime64"}},
        {"y", "The second coordinate.", {"(U)Int8/16/32/64", "Date", "Date32", "DateTime", "DateTime64"}},
    };
    const FunctionDocumentation::Arguments decode_arguments = {
        {"code", "The code of a point on the curve.", {"UInt128"}},
    };
    const FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    const FunctionDocumentation::Category category = FunctionDocumentation::Category::Encoding;

    factory.registerFunction<FunctionSpaceFillingCurveEncode128<Curve::Morton>>(FunctionDocumentation{
        .description = R"(
Calculates the Morton code (Z-order) of a point with two coordinates of up to 64 bits each, as a `UInt128`.
Unlike [`mortonEncode`](#mortonEncode), it does not truncate `UInt64` coordinates to 32 bits.

A signed coordinate, such as `Int64` or `DateTime64`, is encoded with its sign bit flipped, so codes sort the
same way as the coordinates. So the code depends on whether the type of a coordinate is signed, and
`mortonEncode128(toInt64(5), 0)` is not equal to `mortonEncode128(toUInt64(5), 0)`. For unsigned coordinates
below 2^32, the code is equal to `mortonEncode(x, y)`.

The primary key analysis supports `ORDER BY mortonEncode128(x, y)` the same way as `ORDER BY mortonEncode(x, y)`.
)",
        .syntax = "mortonEncode128(x, y)",
        .arguments = encode_arguments,
        .returned_value = {"Returns a `UInt128` code.", {"UInt128"}},
        .examples = {{"Basic usage", "SELECT mortonEncode128(1, 2)", "9"}},
        .introduced_in = introduced_in,
        .category = category});

    factory.registerFunction<FunctionSpaceFillingCurveEncode128<Curve::Hilbert>>(FunctionDocumentation{
        .description = R"(
Calculates the Hilbert curve code of a point with two coordinates of up to 64 bits each, as a `UInt128`.
Unlike [`hilbertEncode`](#hilbertEncode), it does not return 0 for coordinates of 2^32 and above.

A signed coordinate, such as `Int64` or `DateTime64`, is encoded with its sign bit flipped, so neighboring
coordinates have neighboring positions on the curve. So the code depends on whether the type of a coordinate is
signed, and `hilbertEncode128(toInt64(5), 0)` is not equal to `hilbertEncode128(toUInt64(5), 0)`. For unsigned
coordinates below 2^32, the code is equal to `hilbertEncode(x, y)`.

The primary key analysis supports `ORDER BY hilbertEncode128(x, y)` the same way as `ORDER BY hilbertEncode(x, y)`.
)",
        .syntax = "hilbertEncode128(x, y)",
        .arguments = encode_arguments,
        .returned_value = {"Returns a `UInt128` code.", {"UInt128"}},
        .examples = {{"Basic usage", "SELECT hilbertEncode128(3, 4)", "31"}},
        .introduced_in = introduced_in,
        .category = category});

    factory.registerFunction<FunctionSpaceFillingCurveDecode128<Curve::Morton>>(FunctionDocumentation{
        .description = R"(
Decodes a code of [`mortonEncode128`](#mortonEncode128) to the tuple of its two 64-bit coordinates.
A signed coordinate is returned with its sign bit flipped.
)",
        .syntax = "mortonDecode128(code)",
        .arguments = decode_arguments,
        .returned_value = {"Returns a tuple of two coordinates.", {"Tuple(UInt64, UInt64)"}},
        .examples = {{"Basic usage", "SELECT mortonDecode128(9)", "(1,2)"}},
        .introduced_in = introduced_in,
        .category = category});

    factory.registerFunction<FunctionSpaceFillingCurveDecode128<Curve::Hilbert>>(FunctionDocumentation{
        .description = R"(
Decodes a code of [`hilbertEncode128`](#hilbertEncode128) to the tuple of its two 64-bit coordinates.
A signed coordinate is returned with its sign bit flipped.
)",
        .syntax = "hilbertDecode128(code)",
        .arguments = decode_arguments,
        .returned_value = {"Returns a tuple of two coordinates.", {"Tuple(UInt64, UInt64)"}},
        .examples = {{"Basic usage", "SELECT hilbertDecode128(31)", "(3,4)"}},
        .introduced_in = introduced_in,
        .category = category});
}

}

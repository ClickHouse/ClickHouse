#include <Functions/if.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/MaskOperations.h>
#include <Common/Stopwatch.h>
#include <Core/Settings.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NumberTraits.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionIfBase.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/LowCardinalityOfKnownValues.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <optional>
#include <type_traits>

namespace DB
{
namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool optimize_if_transform_const_strings_to_lowcardinality;
    extern const SettingsBool optimize_if_transform_strings_to_enum;
    extern const SettingsBool allow_lossy_numeric_supertype;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace
{

using namespace GatherUtils;

/** Selection function by condition: if(cond, then, else).
  * cond - UInt8
  * then, else - numeric types for which there is a general type, or dates, datetimes, or strings, or arrays of these types.
  * For better performance, try to use branch free code for numeric types(i.e. cond ? a : b --> !!cond * a + !cond * b)
  * The values of 128 bits and wider (numbers, decimals, `UUID`) are chosen without a jump as well, see `selectWideValues`.
*/

template <typename ResultType>
concept is_native_int_or_decimal_v
    = std::is_integral_v<ResultType> || (is_decimal<ResultType> && sizeof(ResultType) <= 8);

/// The values of the array are stored as the type of the result, so they are chosen (and copied) without a conversion.
template <typename Array, typename ResultType>
concept is_array_of_result_type_v = std::is_same_v<typename Array::value_type, ResultType>;

// This macro performs a branch-free conditional assignment for floating point types.
// It uses bitwise operations to avoid branching, which can be beneficial for performance.
#pragma clang diagnostic ignored "-Wundefined-reinterpret-cast"
#define BRANCHFREE_IF_FLOAT(TYPE, vc, va, vb, vr) \
    using UIntType = typename NumberTraits::Construct<false, false, sizeof(TYPE)>::Type; \
    using IntType = typename NumberTraits::Construct<true, false, sizeof(TYPE)>::Type; \
    auto mask = static_cast<UIntType>(static_cast<IntType>(vc) - 1); \
    auto new_a = static_cast<ResultType>(va); \
    auto new_b = static_cast<ResultType>(vb); \
    UIntType uint_a; \
    std::memcpy(&uint_a, &new_a, sizeof(UIntType)); \
    UIntType uint_b; \
    std::memcpy(&uint_b, &new_b, sizeof(UIntType)); \
    UIntType tmp = (~mask & uint_a) | (mask & uint_b); \
    (vr) = *(reinterpret_cast<ResultType *>(&tmp));

template <typename ArrayCond, typename ArrayA, typename ArrayB, typename ArrayResult, typename ResultType>
inline void fillVectorVector(ArrayCond cond, ArrayA a, ArrayB b, ArrayResult & res)
{

    size_t size = cond.size();

    if constexpr (IsWideFixedSizeValue<ResultType>)
    {
        if constexpr (is_array_of_result_type_v<ArrayA, ResultType> && is_array_of_result_type_v<ArrayB, ResultType>)
        {
            selectWideValues<ResultType, false, false>(res.data(), cond.data(), a.data(), b.data(), size);
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                selectWideValue(res[i], cond[i] != 0, static_cast<ResultType>(a[i]), static_cast<ResultType>(b[i]));
        }
        return;
    }

    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (is_native_int_or_decimal_v<ResultType>)
            res[i] = !!cond[i] * static_cast<ResultType>(a[i]) + (!cond[i]) * static_cast<ResultType>(b[i]);
        else if constexpr (std::is_floating_point_v<ResultType>)
        {
            BRANCHFREE_IF_FLOAT(ResultType, !!cond[i], a[i], b[i], res[i])
        }
        else
        {
            res[i] = cond[i] ? static_cast<ResultType>(a[i]) : static_cast<ResultType>(b[i]);
        }
    }
}

template <typename ArrayCond, typename ArrayA, typename B, typename ArrayResult, typename ResultType>
inline void fillVectorConstant(ArrayCond cond, ArrayA a, B b, ArrayResult & res)
{
    size_t size = cond.size();

    if constexpr (IsWideFixedSizeValue<ResultType>)
    {
        const ResultType new_b = static_cast<ResultType>(b);
        if constexpr (is_array_of_result_type_v<ArrayA, ResultType>)
        {
            selectWideValues<ResultType, false, true>(res.data(), cond.data(), a.data(), &new_b, size);
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                selectWideValue(res[i], cond[i] != 0, static_cast<ResultType>(a[i]), new_b);
        }
        return;
    }

    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (is_native_int_or_decimal_v<ResultType>)
            res[i] = !!cond[i] * static_cast<ResultType>(a[i]) + (!cond[i]) * static_cast<ResultType>(b);
        else if constexpr (std::is_floating_point_v<ResultType>)
        {
            BRANCHFREE_IF_FLOAT(ResultType, !!cond[i], a[i], b, res[i])
        }
        else
            res[i] = cond[i] ? static_cast<ResultType>(a[i]) : static_cast<ResultType>(b);
    }
}

template <typename ArrayCond, typename A, typename ArrayB, typename ArrayResult, typename ResultType>
inline void fillConstantVector(ArrayCond cond, A a, ArrayB b, ArrayResult & res)
{
    size_t size = cond.size();

    if constexpr (IsWideFixedSizeValue<ResultType>)
    {
        const ResultType new_a = static_cast<ResultType>(a);
        if constexpr (is_array_of_result_type_v<ArrayB, ResultType>)
        {
            selectWideValues<ResultType, true, false>(res.data(), cond.data(), &new_a, b.data(), size);
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                selectWideValue(res[i], cond[i] != 0, new_a, static_cast<ResultType>(b[i]));
        }
        return;
    }

    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (is_native_int_or_decimal_v<ResultType>)
            res[i] = !!cond[i] * static_cast<ResultType>(a) + (!cond[i]) * static_cast<ResultType>(b[i]);
        else if constexpr (std::is_floating_point_v<ResultType>)
        {
            BRANCHFREE_IF_FLOAT(ResultType, !!cond[i], a, b[i], res[i])
        }
        else
            res[i] = cond[i] ? static_cast<ResultType>(a) : static_cast<ResultType>(b[i]);
    }
}

template <typename ArrayCond, typename A, typename B, typename ArrayResult, typename ResultType>
inline void fillConstantConstant(ArrayCond cond, A a, B b, ArrayResult & res)
{
    size_t size = cond.size();

    /// We manually optimize the loop for types like (U)Int128|256 or Decimal128/256 to avoid branches
    if constexpr (is_over_big_int<ResultType>)
    {
        auto new_a = static_cast<ResultType>(a);
        auto new_b = static_cast<ResultType>(b);

        for (size_t i = 0; i < size; ++i)
        {
            // produces cmpb + sete
            // results in less uops than ResultType{static_cast<MaskType>(cond[i]) - 1};
            uint8_t flag = (cond[i] != 0);

            ResultType mask{};
            std::memset(&mask, flag ? 0xFF : 0x00, sizeof(ResultType));

            res[i] = (mask & new_a) | (~mask & new_b);
        }
    }
    else if constexpr (std::is_same_v<ResultType, Decimal32> || std::is_same_v<ResultType, Decimal64>)
    {
        ResultType new_a = static_cast<ResultType>(a);
        ResultType new_b = static_cast<ResultType>(b);
        for (size_t i = 0; i < size; ++i)
        {
            /// Reuse new_a and new_b to achieve auto-vectorization
            res[i] = cond[i] ? new_a : new_b;
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            res[i] = cond[i] ? static_cast<ResultType>(a) : static_cast<ResultType>(b);
    }
}

template <typename A, typename B, typename ResultType>
struct NumIfImpl
{
    using ArrayCond = PaddedSpan<const UInt8>;
    using ArrayA = typename ColumnVector<A>::ContainerView;
    using ArrayB = typename ColumnVector<B>::ContainerView;
    using ColVecResult = ColumnVector<ResultType>;
    using ArrayResult = typename ColVecResult::Container;

    static ColumnPtr vectorVector(ArrayCond cond, ArrayA a, ArrayB b, UInt32)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size);
        ArrayResult & res = col_res->getData();
        fillVectorVector<ArrayCond, ArrayA, ArrayB, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr vectorConstant(ArrayCond cond, ArrayA a, B b, UInt32)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size);
        ArrayResult & res = col_res->getData();
        fillVectorConstant<ArrayCond, ArrayA, B, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr constantVector(ArrayCond cond, A a, ArrayB b, UInt32)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size);
        ArrayResult & res = col_res->getData();
        fillConstantVector<ArrayCond, A, ArrayB, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr constantConstant(ArrayCond cond, A a, B b, UInt32)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size);
        ArrayResult & res = col_res->getData();

        fillConstantConstant<ArrayCond, A, B, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }
};

template <typename A, typename B, typename R>
struct NumIfImpl<Decimal<A>, Decimal<B>, Decimal<R>>
{
    using ResultType = Decimal<R>;
    using ArrayCond = PaddedSpan<const UInt8>;
    using ArrayA = typename ColumnDecimal<Decimal<A>>::ContainerView;
    using ArrayB = typename ColumnDecimal<Decimal<B>>::ContainerView;
    using ColVecResult = ColumnDecimal<ResultType>;
    using Block = ColumnsWithTypeAndName;
    using ArrayResult = typename ColVecResult::Container;

    static ColumnPtr vectorVector(ArrayCond cond, ArrayA a, ArrayB b, UInt32 scale)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size, scale);
        ArrayResult & res = col_res->getData();
        fillVectorVector<ArrayCond, ArrayA, ArrayB, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr vectorConstant(ArrayCond cond, ArrayA a, B b, UInt32 scale)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size, scale);
        ArrayResult & res = col_res->getData();
        fillVectorConstant<ArrayCond, ArrayA, B, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr constantVector(ArrayCond cond, A a, ArrayB b, UInt32 scale)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size, scale);
        ArrayResult & res = col_res->getData();
        fillConstantVector<ArrayCond, A, ArrayB, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }

    static ColumnPtr constantConstant(ArrayCond cond, A a, B b, UInt32 scale)
    {
        size_t size = cond.size();
        auto col_res = ColVecResult::create(size, scale);
        ArrayResult & res = col_res->getData();

        fillConstantConstant<ArrayCond, A, B, ArrayResult, ResultType>(cond, a, b, res);
        return col_res;
    }
};


class FunctionIf final : public FunctionIfBase
{
public:
    static constexpr auto name = "if";
    static FunctionPtr create(ContextPtr context)
    {
        auto const & settings = context->getSettingsRef();
        auto const use_variant_as_common_type = settings[Setting::use_variant_as_common_type];
        auto const use_low_cardinality_optimisation = settings[Setting::optimize_if_transform_const_strings_to_lowcardinality] && !settings[Setting::optimize_if_transform_strings_to_enum];
        return std::make_shared<FunctionIf>(use_variant_as_common_type, settings[Setting::allow_lossy_numeric_supertype], use_low_cardinality_optimisation);
    }

    explicit FunctionIf(bool use_variant_when_no_common_type_ = false, bool allow_lossy_numeric_supertype_ = false, bool use_low_cardinality_optimisation_ = false)
        : FunctionIfBase()
        , use_variant_when_no_common_type(use_variant_when_no_common_type_)
        , allow_lossy_numeric_supertype(allow_lossy_numeric_supertype_)
        , use_low_cardinality_optimisation(use_low_cardinality_optimisation_)
    {
    }

private:
    bool use_variant_when_no_common_type = false;
    bool allow_lossy_numeric_supertype = false;
    bool use_low_cardinality_optimisation = false;

    template <typename T0, typename T1>
    static UInt32 decimalScale(const ColumnsWithTypeAndName & arguments [[maybe_unused]])
    {
        if constexpr (is_decimal<T0> && is_decimal<T1>)
        {
            UInt32 left_scale = getDecimalScale(*arguments[1].type);
            UInt32 right_scale = getDecimalScale(*arguments[2].type);
            if (left_scale != right_scale)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Conditional functions with different Decimal scales");
            return left_scale;
        }
        else
            return std::numeric_limits<UInt32>::max();
    }

    template <typename T0, typename T1, typename ColVecT0, typename ColVecT1>
    ColumnPtr executeRightType(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] const ColumnsWithTypeAndName & arguments,
        [[maybe_unused]] const ColVecT0 * col_left) const
    {
        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if constexpr (std::is_same_v<ResultType, NumberTraits::Error>)
        {
            return nullptr;
        }
        else
        {
            const IColumn * col_right_untyped = arguments[2].column.get();
            UInt32 scale = decimalScale<T0, T1>(arguments);

            if (const auto * col_right_vec = checkAndGetColumn<ColVecT1>(col_right_untyped))
            {
                return NumIfImpl<T0, T1, ResultType>::vectorVector(
                    cond_col->getData(), col_left->getData(), col_right_vec->getData(), scale);
            }
            if (const auto * col_right_const = checkAndGetColumnConst<ColVecT1>(col_right_untyped))
            {
                return NumIfImpl<T0, T1, ResultType>::vectorConstant(
                    cond_col->getData(), col_left->getData(), col_right_const->template getValue<T1>(), scale);
            }

            return nullptr;
        }
    }

    template <typename T0, typename T1, typename ColVecT0, typename ColVecT1>
    ColumnPtr executeConstRightType(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] const ColumnsWithTypeAndName & arguments,
        [[maybe_unused]] const ColumnConst * col_left) const
    {
        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if constexpr (std::is_same_v<ResultType, NumberTraits::Error>)
        {
            return nullptr;
        }
        else
        {
            const IColumn * col_right_untyped = arguments[2].column.get();
            UInt32 scale = decimalScale<T0, T1>(arguments);

            if (const auto * col_right_vec = checkAndGetColumn<ColVecT1>(col_right_untyped))
            {
                return NumIfImpl<T0, T1, ResultType>::constantVector(
                    cond_col->getData(), col_left->template getValue<T0>(), col_right_vec->getData(), scale);
            }
            if (const auto * col_right_const = checkAndGetColumnConst<ColVecT1>(col_right_untyped))
            {
                return NumIfImpl<T0, T1, ResultType>::constantConstant(
                    cond_col->getData(), col_left->template getValue<T0>(), col_right_const->template getValue<T1>(), scale);
            }

            return nullptr;
        }
    }

    template <typename T0, typename T1, typename ColVecT0, typename ColVecT1>
    ColumnPtr executeRightTypeArray(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] const ColumnsWithTypeAndName & arguments,
        [[maybe_unused]] const DataTypePtr & result_type,
        [[maybe_unused]] const ColumnArray * col_left_array,
        [[maybe_unused]] size_t input_rows_count) const
    {
        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if constexpr (std::is_same_v<ResultType, NumberTraits::Error>)
        {
            return nullptr;
        }
        else
        {
            const IColumn * col_right_untyped = arguments[2].column.get();

            if (const auto * col_right_array = checkAndGetColumn<ColumnArray>(col_right_untyped))
            {
                const ColVecT1 * col_right_vec = checkAndGetColumn<ColVecT1>(&col_right_array->getData());
                if (!col_right_vec)
                    return nullptr;

                auto res = result_type->createColumn();
                auto & arr_res = assert_cast<ColumnArray &>(*res);

                conditional(
                    NumericArraySource<T0>(*col_left_array),
                    NumericArraySource<T1>(*col_right_array),
                    NumericArraySink<ResultType>(arr_res.getData(), arr_res.getOffsets(), input_rows_count),
                    cond_col->getData());

                return res;
            }
            if (const auto * col_right_const_array = checkAndGetColumnConst<ColumnArray>(col_right_untyped))
            {
                const ColumnArray * col_right_const_array_data = checkAndGetColumn<ColumnArray>(&col_right_const_array->getDataColumn());
                if (!checkColumn<ColVecT1>(&col_right_const_array_data->getData()))
                    return nullptr;

                auto res = result_type->createColumn();
                auto & arr_res = assert_cast<ColumnArray &>(*res);

                conditional(
                    NumericArraySource<T0>(*col_left_array),
                    ConstSource<NumericArraySource<T1>>(*col_right_const_array),
                    NumericArraySink<ResultType>(arr_res.getData(), arr_res.getOffsets(), input_rows_count),
                    cond_col->getData());

                return res;
            }

            return nullptr;
        }
    }

    template <typename T0, typename T1, typename ColVecT0, typename ColVecT1>
    ColumnPtr executeConstRightTypeArray(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] const ColumnsWithTypeAndName & arguments,
        [[maybe_unused]] const DataTypePtr & result_type,
        [[maybe_unused]] const ColumnConst * col_left_const_array,
        [[maybe_unused]] size_t input_rows_count) const
    {
        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if constexpr (std::is_same_v<ResultType, NumberTraits::Error>)
        {
            return nullptr;
        }
        else
        {
            const IColumn * col_right_untyped = arguments[2].column.get();

            if (const auto * col_right_array = checkAndGetColumn<ColumnArray>(col_right_untyped))
            {
                const ColVecT1 * col_right_vec = checkAndGetColumn<ColVecT1>(&col_right_array->getData());

                if (!col_right_vec)
                    return nullptr;

                auto res = result_type->createColumn();
                auto & arr_res = assert_cast<ColumnArray &>(*res);

                conditional(
                    ConstSource<NumericArraySource<T0>>(*col_left_const_array),
                    NumericArraySource<T1>(*col_right_array),
                    NumericArraySink<ResultType>(arr_res.getData(), arr_res.getOffsets(), input_rows_count),
                    cond_col->getData());

                return res;
            }
            if (const auto * col_right_const_array = checkAndGetColumnConst<ColumnArray>(col_right_untyped))
            {
                const ColumnArray * col_right_const_array_data = checkAndGetColumn<ColumnArray>(&col_right_const_array->getDataColumn());
                if (!checkColumn<ColVecT1>(&col_right_const_array_data->getData()))
                    return nullptr;

                auto res = result_type->createColumn();
                auto & arr_res = assert_cast<ColumnArray &>(*res);

                conditional(
                    ConstSource<NumericArraySource<T0>>(*col_left_const_array),
                    ConstSource<NumericArraySource<T1>>(*col_right_const_array),
                    NumericArraySink<ResultType>(arr_res.getData(), arr_res.getOffsets(), input_rows_count),
                    cond_col->getData());

                return res;
            }

            return nullptr;
        }
    }

    template <typename T0, typename T1>
    ColumnPtr executeTyped(
        const ColumnUInt8 * cond_col, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        using ColVecT0 = ColumnVectorOrDecimal<T0>;
        using ColVecT1 = ColumnVectorOrDecimal<T1>;

        const IColumn * col_left_untyped = arguments[1].column.get();

        ColumnPtr right_column = nullptr;

        if (const auto * col_left = checkAndGetColumn<ColVecT0>(col_left_untyped))
        {
            right_column = executeRightType<T0, T1, ColVecT0, ColVecT1>(cond_col, arguments, col_left);
        }
        else if (const auto * col_const_left = checkAndGetColumnConst<ColVecT0>(col_left_untyped))
        {
            right_column = executeConstRightType<T0, T1, ColVecT0, ColVecT1>(cond_col, arguments, col_const_left);
        }
        else if constexpr (std::is_same_v<T0, T1>)
        {
            /// Arrays of numbers of different types do not get here: `executeImpl` converts them to the type of the result.
            /// So the loops over arrays are compiled for every type, and not for every pair of types.
            if (const auto * col_arr_left = checkAndGetColumn<ColumnArray>(col_left_untyped))
            {
                if (auto col_arr_left_elems = checkAndGetColumn<ColVecT0>(&col_arr_left->getData()))
                {
                    right_column = executeRightTypeArray<T0, T1, ColVecT0, ColVecT1>(
                        cond_col, arguments, result_type, col_arr_left, input_rows_count);
                }
            }
            else if (const auto * col_const_arr_left = checkAndGetColumnConst<ColumnArray>(col_left_untyped))
            {
                if (checkColumn<ColVecT0>(&assert_cast<const ColumnArray &>(col_const_arr_left->getDataColumn()).getData()))
                {
                    right_column = executeConstRightTypeArray<T0, T1, ColVecT0, ColVecT1>(
                        cond_col, arguments, result_type, col_const_arr_left, input_rows_count);
                }
            }
        }

        return right_column;
    }

    static ColumnPtr executeString(const ColumnUInt8 * cond_col, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
    {
        const IColumn * col_then_untyped = arguments[1].column.get();
        const IColumn * col_else_untyped = arguments[2].column.get();

        const ColumnString * col_then = checkAndGetColumn<ColumnString>(col_then_untyped);
        const ColumnString * col_else = checkAndGetColumn<ColumnString>(col_else_untyped);
        const ColumnFixedString * col_then_fixed = checkAndGetColumn<ColumnFixedString>(col_then_untyped);
        const ColumnFixedString * col_else_fixed = checkAndGetColumn<ColumnFixedString>(col_else_untyped);
        const ColumnConst * col_then_const = checkAndGetColumnConst<ColumnString>(col_then_untyped);
        const ColumnConst * col_else_const = checkAndGetColumnConst<ColumnString>(col_else_untyped);
        const ColumnConst * col_then_const_fixed = checkAndGetColumnConst<ColumnFixedString>(col_then_untyped);
        const ColumnConst * col_else_const_fixed = checkAndGetColumnConst<ColumnFixedString>(col_else_untyped);

        PaddedSpan<const UInt8> cond_data = cond_col->getData();
        size_t rows = cond_data.size();

        if (isFixedString(result_type))
        {
            /// The result is FixedString.

            auto col_res_untyped = result_type->createColumn();
            ColumnFixedString * col_res = assert_cast<ColumnFixedString *>(col_res_untyped.get());
            auto sink = FixedStringSink(*col_res, rows);

            if (col_then_fixed && col_else_fixed)
                conditional(FixedStringSource(*col_then_fixed), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else_const_fixed)
                conditional(FixedStringSource(*col_then_fixed), ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else_fixed)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else_const_fixed)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed),
                            ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else
                return nullptr;

            return col_res_untyped;
        }

        if (isString(result_type))
        {
            /// The result is String.

            auto col_res = ColumnString::create();
            auto sink = StringSink(*col_res, rows);

            if (col_then && col_else)
                conditional(StringSource(*col_then), StringSource(*col_else), sink, cond_data);
            else if (col_then && col_else_const)
                conditional(StringSource(*col_then), ConstSource<StringSource>(*col_else_const), sink, cond_data);
            else if (col_then_const && col_else)
                conditional(ConstSource<StringSource>(*col_then_const), StringSource(*col_else), sink, cond_data);
            else if (col_then_const && col_else_const)
                conditional(ConstSource<StringSource>(*col_then_const), ConstSource<StringSource>(*col_else_const), sink, cond_data);
            else if (col_then && col_else_fixed)
                conditional(StringSource(*col_then), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else)
                conditional(FixedStringSource(*col_then_fixed), StringSource(*col_else), sink, cond_data);
            else if (col_then_const && col_else_fixed)
                conditional(ConstSource<StringSource>(*col_then_const), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else_const)
                conditional(FixedStringSource(*col_then_fixed), ConstSource<StringSource>(*col_else_const), sink, cond_data);
            else if (col_then && col_else_const_fixed)
                conditional(StringSource(*col_then), ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed), StringSource(*col_else), sink, cond_data);
            else if (col_then_const && col_else_const_fixed)
                conditional(ConstSource<StringSource>(*col_then_const), ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else_const)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed), ConstSource<StringSource>(*col_else_const), sink, cond_data);
            else if (col_then_fixed && col_else_fixed)
                conditional(FixedStringSource(*col_then_fixed), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else_const_fixed)
                conditional(FixedStringSource(*col_then_fixed), ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else_fixed)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_const_fixed && col_else_const_fixed)
                conditional(ConstSource<FixedStringSource>(*col_then_const_fixed),
                            ConstSource<FixedStringSource>(*col_else_const_fixed), sink, cond_data);
            else
                return nullptr;

            return col_res;
        }

        return nullptr;
    }

    static ColumnPtr executeGenericArray(const ColumnUInt8 * cond_col, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
    {
        /// For generic implementation, arrays must be of same type.
        if (!arguments[1].type->equals(*arguments[2].type))
            return nullptr;

        const IColumn * col_then_untyped = arguments[1].column.get();
        const IColumn * col_else_untyped = arguments[2].column.get();

        const ColumnArray * col_arr_then = checkAndGetColumn<ColumnArray>(col_then_untyped);
        const ColumnArray * col_arr_else = checkAndGetColumn<ColumnArray>(col_else_untyped);
        const ColumnConst * col_arr_then_const = checkAndGetColumnConst<ColumnArray>(col_then_untyped);
        const ColumnConst * col_arr_else_const = checkAndGetColumnConst<ColumnArray>(col_else_untyped);

        PaddedSpan<const UInt8> cond_data = cond_col->getData();
        size_t rows = cond_data.size();

        if ((col_arr_then || col_arr_then_const)
            && (col_arr_else || col_arr_else_const))
        {
            auto res = result_type->createColumn();
            auto * col_res = assert_cast<ColumnArray *>(res.get());

            if (typeid_cast<const ColumnString *>(&col_res->getData()))
            {
                const ColumnArray & then_array = col_arr_then ? *col_arr_then : assert_cast<const ColumnArray &>(col_arr_then_const->getDataColumn());
                const ColumnArray & else_array = col_arr_else ? *col_arr_else : assert_cast<const ColumnArray &>(col_arr_else_const->getDataColumn());
                executeArraysOfStrings(cond_data, then_array, col_arr_then_const != nullptr, else_array, col_arr_else_const != nullptr, *col_res);
            }
            else if (col_arr_then && col_arr_else)
                conditional(GenericArraySource(*col_arr_then), GenericArraySource(*col_arr_else), GenericArraySink(col_res->getData(), col_res->getOffsets(), rows), cond_data);
            else if (col_arr_then && col_arr_else_const)
                conditional(GenericArraySource(*col_arr_then), ConstSource<GenericArraySource>(*col_arr_else_const), GenericArraySink(col_res->getData(), col_res->getOffsets(), rows), cond_data);
            else if (col_arr_then_const && col_arr_else)
                conditional(ConstSource<GenericArraySource>(*col_arr_then_const), GenericArraySource(*col_arr_else), GenericArraySink(col_res->getData(), col_res->getOffsets(), rows), cond_data);
            else if (col_arr_then_const && col_arr_else_const)
                conditional(ConstSource<GenericArraySource>(*col_arr_then_const), ConstSource<GenericArraySource>(*col_arr_else_const), GenericArraySink(col_res->getData(), col_res->getOffsets(), rows), cond_data);
            else
                return nullptr;
            return res;
        }

        return nullptr;
    }

    static void executeArraysOfStrings(
        PaddedSpan<const UInt8> cond,
        const ColumnArray & then_array,
        bool then_is_const,
        const ColumnArray & else_array,
        bool else_is_const,
        ColumnArray & res)
    {
        const auto & then_strings = assert_cast<const ColumnString &>(then_array.getData());
        const auto & else_strings = assert_cast<const ColumnString &>(else_array.getData());
        const auto & then_offsets_column = assert_cast<const ColumnArray::ColumnOffsets &>(then_array.getOffsetsColumn());
        const auto & else_offsets_column = assert_cast<const ColumnArray::ColumnOffsets &>(else_array.getOffsetsColumn());

        auto & res_offsets = res.getOffsets();
        const size_t rows = cond.size();
        res_offsets.resize(rows);

        /// The choices in the loops follow the condition, which is data: a branch on it is mispredicted for half of
        /// the rows of a random condition. The compiler turns a plain choice between values known before the loop into
        /// such a branch (on AArch64 and on x86-64), and `__builtin_unpredictable` does not prevent it inside a loop.
        /// So both sides are put in an array, and the index into it is hidden from the compiler: the choice is a load.
        struct Side
        {
            const ColumnString::Offset * offsets;
            const ColumnString::Offset * string_offsets;
            const UInt8 * chars;
            size_t row_mask;
        };
        const Side sides[2] = {
            {else_offsets_column.getData().data(), else_strings.getOffsets().data(), else_strings.getChars().data(), else_is_const ? 0 : ~size_t(0)},
            {then_offsets_column.getData().data(), then_strings.getOffsets().data(), then_strings.getChars().data(), then_is_const ? 0 : ~size_t(0)}};
        auto choose_side = [&](size_t i) -> const Side &
        {
            size_t index = cond[i] != 0;
            __asm__("" : "+r"(index));
            return sides[index];
        };

        size_t elements = 0;
        size_t chars = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            const Side & side = choose_side(i);
            const ColumnString::Offset * offsets = side.offsets;
            const ColumnString::Offset * string_offsets = side.string_offsets;
            const ssize_t row = i & side.row_mask;
            elements += offsets[row] - offsets[row - 1];
            chars += string_offsets[ssize_t(offsets[row]) - 1] - string_offsets[ssize_t(offsets[row - 1]) - 1];
            res_offsets[i] = elements;
        }

        auto & res_strings = assert_cast<ColumnString &>(res.getData());
        auto & res_chars = res_strings.getChars();
        auto & res_string_offsets = res_strings.getOffsets();
        res_chars.resize_exact(chars);
        res_string_offsets.resize_exact(elements);

        UInt8 * out_chars = res_chars.data();
        ColumnString::Offset * out_offsets = res_string_offsets.data();
        ColumnString::Offset out_chars_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            const Side & side = choose_side(i);
            const ColumnString::Offset * offsets = side.offsets;
            const ColumnString::Offset * string_offsets = side.string_offsets;
            const ssize_t row = i & side.row_mask;

            const ssize_t begin = offsets[row - 1];
            const size_t size = offsets[row] - offsets[row - 1];
            const size_t chars_begin = string_offsets[begin - 1];
            const size_t chars_size = string_offsets[begin + ssize_t(size) - 1] - chars_begin;

            memcpy(out_chars + out_chars_offset, side.chars + chars_begin, chars_size);
            for (size_t k = 0; k < size; ++k)
                out_offsets[k] = string_offsets[begin + ssize_t(k)] - chars_begin + out_chars_offset;
            out_offsets += size;
            out_chars_offset += chars_size;
        }
    }

    [[nodiscard]] ColumnPtr executeTuple(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        /// Calculate function for each corresponding elements of tuples.

        const ColumnWithTypeAndName & arg1 = arguments[1];
        const ColumnWithTypeAndName & arg2 = arguments[2];

        Columns col1_contents;
        Columns col2_contents;

        if (const ColumnTuple * tuple1 = typeid_cast<const ColumnTuple *>(arg1.column.get()))
            col1_contents = tuple1->getColumnsCopy();
        else if (const ColumnConst * const_tuple = checkAndGetColumnConst<ColumnTuple>(arg1.column.get()))
            col1_contents = convertConstTupleToConstantElements(*const_tuple);
        else
            return nullptr;

        if (const ColumnTuple * tuple2 = typeid_cast<const ColumnTuple *>(arg2.column.get()))
            col2_contents = tuple2->getColumnsCopy();
        else if (const ColumnConst * const_tuple = checkAndGetColumnConst<ColumnTuple>(arg2.column.get()))
            col2_contents = convertConstTupleToConstantElements(*const_tuple);
        else
            return nullptr;

        const DataTypeTuple & type1 = static_cast<const DataTypeTuple &>(*arg1.type);
        const DataTypeTuple & type2 = static_cast<const DataTypeTuple &>(*arg2.type);
        const DataTypeTuple & tuple_result = static_cast<const DataTypeTuple &>(*result_type);

        ColumnsWithTypeAndName temporary_columns(3);
        temporary_columns[0] = arguments[0];

        const size_t tuple_size = tuple_result.getElements().size();

        if (type1.getElements().size() != tuple_size
            || type2.getElements().size() != tuple_size
            || col1_contents.size() != tuple_size
            || col2_contents.size() != tuple_size)
            return nullptr;

        if (tuple_size == 0)
            return ColumnTuple::create(input_rows_count);

        Columns tuple_columns(tuple_size);

        for (size_t i = 0; i < tuple_size; ++i)
        {
            temporary_columns[1] = {col1_contents[i], type1.getElements()[i], {}};
            temporary_columns[2] = {col2_contents[i], type2.getElements()[i], {}};

            /// The result for one element can be constant (for example NULL in both branches), a tuple element cannot.
            tuple_columns[i] = executeImpl(temporary_columns, tuple_result.getElements()[i], input_rows_count)->convertToFullColumnIfConst();
        }

        return ColumnTuple::create(tuple_columns);
    }

    [[nodiscard]] ColumnPtr executeMap(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        auto extract_kv_from_map = [](const ColumnMap * map)
        {
            const ColumnTuple & tuple = map->getNestedData();
            const auto & keys = tuple.getColumnPtr(0);
            const auto & values = tuple.getColumnPtr(1);
            const auto & offsets = map->getNestedColumn().getOffsetsPtr();
            return std::make_pair(ColumnArray::create(keys, offsets), ColumnArray::create(values, offsets));
        };

        /// Extract keys and values from both arguments
        Columns key_cols(2);
        Columns value_cols(2);
        for (size_t i = 0; i < 2; ++i)
        {
            const auto & arg = arguments[i + 1];
            if (const ColumnMap * map = checkAndGetColumn<ColumnMap>(arg.column.get()))
            {
                auto [key_col, value_col] = extract_kv_from_map(map);
                key_cols[i] = std::move(key_col);
                value_cols[i] = std::move(value_col);
            }
            else if (const ColumnConst * const_map = checkAndGetColumnConst<ColumnMap>(arg.column.get()))
            {
                const ColumnMap * map_data = assert_cast<const ColumnMap *>(&const_map->getDataColumn());
                auto [key_col, value_col] = extract_kv_from_map(map_data);

                size_t size = const_map->size();
                key_cols[i] = ColumnConst::create(std::move(key_col), size);
                value_cols[i] = ColumnConst::create(std::move(value_col), size);
            }
            else
                return nullptr;
        }

        /// Compose temporary columns for keys and values
        ColumnsWithTypeAndName key_columns(3);
        key_columns[0] = arguments[0];
        ColumnsWithTypeAndName value_columns(3);
        value_columns[0] = arguments[0];
        for (size_t i = 0; i < 2; ++i)
        {
            const auto & arg = arguments[i + 1];
            const DataTypeMap & type = static_cast<const DataTypeMap &>(*arg.type);
            const auto & key_type = type.getKeyType();
            const auto & value_type = type.getValueType();
            key_columns[i + 1] = {key_cols[i], make_intrusive<DataTypeArray>(key_type), {}};
            value_columns[i + 1] = {value_cols[i], make_intrusive<DataTypeArray>(value_type), {}};
        }

        /// Calculate function corresponding keys and values in map
        const DataTypeMap & map_result_type = static_cast<const DataTypeMap &>(*result_type);
        auto key_result_type = make_intrusive<DataTypeArray>(map_result_type.getKeyType());
        auto value_result_type = make_intrusive<DataTypeArray>(map_result_type.getValueType());
        ColumnPtr key_result = executeImpl(key_columns, key_result_type, input_rows_count);
        ColumnPtr value_result = executeImpl(value_columns, value_result_type, input_rows_count);

        /// key_result and value_result are not constant columns otherwise we won't reach here in executeMap
        const auto * key_array = assert_cast<const ColumnArray *>(key_result.get());
        const auto * value_array = assert_cast<const ColumnArray *>(value_result.get());
        if (!key_array)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Key result column should be {} instead of {} in executeMap of function {}",
                key_result_type->getName(),
                key_result->getName(),
                getName());
        if (!value_array)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Value result column should be {} instead of {} in executeMap of function {}",
                key_result_type->getName(),
                value_result->getName(),
                getName());
        if (!key_array->hasEqualOffsets(*value_array))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Key array and value array must have equal sizes in executeMap of function {}", getName());

        auto nested_column = ColumnArray::create(
            ColumnTuple::create(Columns{key_array->getDataPtr(), value_array->getDataPtr()}), key_array->getOffsetsPtr());
        return ColumnMap::create(std::move(nested_column));
    }

    static void insertFromThenOrElse(
        IColumn & result, PaddedSpan<const UInt8> cond, const IColumn & then_col, const IColumn & else_col)
    {
        const bool then_is_const = isColumnConst(then_col);
        const bool else_is_const = isColumnConst(else_col);
        const IColumn & then_source = then_is_const ? assert_cast<const ColumnConst &>(then_col).getDataColumn() : then_col;
        const IColumn & else_source = else_is_const ? assert_cast<const ColumnConst &>(else_col).getDataColumn() : else_col;
        result.insertFromEither(then_source, then_is_const, else_source, else_is_const, cond);
    }

    static ColumnPtr executeGenericWithType(
        const ColumnUInt8 * cond_col, const ColumnsWithTypeAndName & arguments, size_t input_rows_count, const DataTypePtr & common_type)
    {
        /// Convert both columns to the given common type.
        const ColumnWithTypeAndName & arg1 = arguments[1];
        const ColumnWithTypeAndName & arg2 = arguments[2];

        ColumnPtr col_then = castColumn(arg1, common_type);
        ColumnPtr col_else = castColumn(arg2, common_type);

        MutableColumnPtr result_column = common_type->createColumn();
        result_column->reserve(input_rows_count);

        insertFromThenOrElse(*result_column, cond_col->getData(), *col_then, *col_else);
        return result_column;
    }

    static ColumnPtr executeGeneric(
        const ColumnUInt8 * cond_col,
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count)
    {
        /// Use `result_type` (the analyzer's declared return type) directly as the target.
        /// Re-deriving a common type from the live argument types here can diverge from
        /// `result_type` when other planner passes (for example `IfConstantConditionPass`
        /// folding `if(1, X, Y)` to `X`) replace child nodes with semantically-equivalent
        /// ones whose types still differ in flags that affect supertype inference
        /// (such as `canUnsignedBeSigned` on `DataTypeUInt64`). See issue #105649.
        const ColumnWithTypeAndName & arg1 = arguments[1];
        const ColumnWithTypeAndName & arg2 = arguments[2];

        ColumnPtr col_then = castColumn(arg1, result_type);
        ColumnPtr col_else = castColumn(arg2, result_type);

        MutableColumnPtr result_column = result_type->createColumn();
        result_column->reserve(input_rows_count);

        insertFromThenOrElse(*result_column, cond_col->getData(), *col_then, *col_else);
        return result_column;
    }

    /// Cast `arg` to `result_type`. Differs from `castColumn` only for `FixedString` -> `String`:
    /// `castColumn` trims the `FixedString`'s trailing NUL padding, but the non-const dispatch
    /// in `executeString` (which uses `FixedStringSource` -> `StringSink`) copies all `N` bytes
    /// verbatim and keeps the padding. The const-cond fast path uses this helper so it matches
    /// the non-const path and the constness of the condition cannot flip the result. Other
    /// conversions go through `castColumn` unchanged.
    static ColumnPtr castForIf(const ColumnWithTypeAndName & arg, const DataTypePtr & result_type)
    {
        const auto src_inner = removeNullable(arg.type);
        const auto dst_inner = removeNullable(result_type);
        if (!isFixedString(src_inner) || !isString(dst_inner))
            return castColumn(arg, result_type);

        /// Unwrap `ColumnConst` and `ColumnNullable` to reach the underlying `ColumnFixedString`.
        ColumnPtr column = arg.column;
        const ColumnConst * const_wrapper = checkAndGetColumn<ColumnConst>(column.get());
        if (const_wrapper)
            column = const_wrapper->getDataColumnPtr();

        const ColumnNullable * nullable_wrapper = checkAndGetColumn<ColumnNullable>(column.get());
        if (nullable_wrapper)
            column = nullable_wrapper->getNestedColumnPtr();

        const ColumnFixedString * fs = checkAndGetColumn<ColumnFixedString>(column.get());
        if (!fs)
            return castColumn(arg, result_type);

        const size_t n = fs->getN();
        const size_t rows = fs->size();
        const auto & in_chars = fs->getChars();

        /// `ColumnString` stores raw bytes without a NUL terminator (per the comment
        /// in `ColumnString.h`: "strings are not zero-terminated and could contain
        /// zero bytes in the middle"). Write exactly `n` bytes per row.
        auto str_column = ColumnString::create();
        auto & out_chars = str_column->getChars();
        auto & out_offsets = str_column->getOffsets();
        out_chars.resize_exact(rows * n);
        out_offsets.resize_exact(rows);

        size_t out_offset = 0;
        for (size_t i = 0; i < rows; ++i)
        {
            memcpy(out_chars.data() + out_offset, in_chars.data() + i * n, n);
            out_offset += n;
            out_offsets[i] = out_offset;
        }

        ColumnPtr result = std::move(str_column);

        if (nullable_wrapper)
            result = ColumnNullable::create(result, nullable_wrapper->tryGetNullMapColumnPtr());
        else if (result_type->isNullable())
            result = ColumnNullable::create(result, ColumnUInt8::create(rows, UInt8{0}));

        if (const_wrapper)
            result = ColumnConst::create(result, const_wrapper->size());

        return result;
    }

    [[nodiscard]] ColumnPtr executeForConstAndNullableCondition(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t /*input_rows_count*/) const
    {
        const ColumnWithTypeAndName & arg_cond = arguments[0];
        bool cond_is_null = arg_cond.column->onlyNull();

        ColumnPtr not_const_condition = arg_cond.column;
        bool cond_is_const = false;
        bool cond_is_true = false;
        bool cond_is_false = false;
        if (const auto * const_arg = checkAndGetColumn<ColumnConst>(&*arg_cond.column))
        {
            cond_is_const = true;
            not_const_condition = const_arg->getDataColumnPtr();
            ColumnPtr data_column = const_arg->getDataColumnPtr();
            if (const auto * const_nullable_arg = checkAndGetColumn<ColumnNullable>(&*data_column))
            {
                data_column = const_nullable_arg->getNestedColumnPtr();
                if (!data_column->empty())
                    cond_is_null = cond_is_null || const_nullable_arg->isNullAt(0);
            }

            if (!cond_is_null && !data_column->empty())
            {
                cond_is_true = checkAndGetColumn<ColumnUInt8>(*data_column).getBool(0);
                cond_is_false = !cond_is_true;
            }
        }

        const auto & column1 = arguments[1];
        const auto & column2 = arguments[2];

        if (cond_is_true)
            return castForIf(column1, result_type);
        if (cond_is_false || cond_is_null)
            return castForIf(column2, result_type);

        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*not_const_condition))
        {
            ColumnPtr new_cond_column = nullable->getNestedColumnPtr();
            size_t column_size = arg_cond.column->size();

            if (checkAndGetColumn<ColumnUInt8>(&*new_cond_column))
            {
                /// Without a null map the condition has no NULLs, and the nested column is used as is.
                if (auto cond_null_map = nullable->tryGetNullMapData())
                {
                    auto nested_column_copy = new_cond_column->cloneResized(new_cond_column->size());
                    typeid_cast<ColumnUInt8 *>(nested_column_copy.get())->applyZeroMap(*cond_null_map);
                    new_cond_column = std::move(nested_column_copy);
                }

                if (cond_is_const)
                    new_cond_column = ColumnConst::create(new_cond_column, column_size);
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of {} condition", arg_cond.column->getName(), getName());

            ColumnsWithTypeAndName temporary_columns
            {
                { new_cond_column, removeNullable(arg_cond.type), arg_cond.name },
                column1,
                column2,
            };

            return executeImpl(temporary_columns, result_type, new_cond_column->size());
        }

        return nullptr;
    }

    template <typename AnyColumnPtr>
    static ColumnPtr materializeColumnIfConst(const AnyColumnPtr & column)
    {
        return column->convertToFullColumnIfConst();
    }

    static ColumnPtr makeNullableColumnIfNot(const ColumnPtr & column)
    {
        auto materialized = materializeColumnIfConst(column);

        if (isColumnNullable(*materialized))
            return materialized;

        return ColumnNullable::create(materialized, ColumnUInt8::create(column->size(), static_cast<UInt8>(0)));
    }

    /// Return nested column recursively removing Nullable, examples:
    /// Nullable(size = 1, Int32(size = 1), UInt8(size = 1)) -> Int32(size = 1)
    /// Const(size = 0, Nullable(size = 1, Int32(size = 1), UInt8(size = 1))) ->
    /// Const(size = 0, Int32(size = 1))
    static ColumnPtr recursiveGetNestedColumnWithoutNullable(const ColumnPtr & column)
    {
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*column))
        {
            /// Nullable cannot contain Nullable
            return nullable->getNestedColumnPtr();
        }
        if (const auto * column_const = checkAndGetColumn<ColumnConst>(&*column))
        {
            /// Save Constant, but remove Nullable
            return ColumnConst::create(recursiveGetNestedColumnWithoutNullable(column_const->getDataColumnPtr()), column->size());
        }

        return column;
    }

    /// Return the null map column from a Nullable column, looking through ColumnConst, or nullptr if there are no NULLs, examples:
    /// Nullable(size = N, Int32(size = N), UInt8(size = N)) -> UInt8(size = N)
    /// Const(size = N, Nullable(size = 1, Int32(size = 1), UInt8(size = 1))) ->
    /// Const(size = N, UInt8(size = 1))
    static ColumnPtr recursiveGetNullMapFromNullable(const ColumnPtr & column)
    {
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&*column))
            return nullable->tryGetNullMapColumnPtr();
        if (const auto * column_const = checkAndGetColumn<ColumnConst>(&*column))
        {
            if (const auto * nullable_inner = checkAndGetColumn<ColumnNullable>(&column_const->getDataColumn()))
            {
                if (ColumnPtr inner_null_map = nullable_inner->tryGetNullMapColumnPtr())
                    return ColumnConst::create(inner_null_map, column_const->size());
            }
        }
        return nullptr;
    }

    [[nodiscard]] ColumnPtr executeForNullableThenElse(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        /// If result type is Variant/Dynamic, we don't need to remove Nullable.
        if (isVariant(result_type) || isDynamic(result_type))
            return nullptr;

        const ColumnWithTypeAndName & arg_cond = arguments[0];
        const ColumnWithTypeAndName arg_then = castNullableEnumToResultType(arguments[1], result_type);
        const ColumnWithTypeAndName arg_else = castNullableEnumToResultType(arguments[2], result_type);

        const bool then_is_nullable = arg_then.type->isNullable();
        const bool else_is_nullable = arg_else.type->isNullable();

        if (!then_is_nullable && !else_is_nullable)
            return nullptr;

        /** Calculate null mask of result and nested column separately.
          */
        ColumnPtr result_null_mask;

        /// A `Nullable` column without a null map has no NULLs.
        auto has_no_null_map = [](const ColumnPtr & column)
        {
            const auto * nullable = checkAndGetColumn<ColumnNullable>(&*column);
            return nullable && !nullable->hasNullMap();
        };

        ColumnPtr then_null_mask = then_is_nullable && !has_no_null_map(arg_then.column) ? recursiveGetNullMapFromNullable(arg_then.column) : nullptr;
        ColumnPtr else_null_mask = else_is_nullable && !has_no_null_map(arg_else.column) ? recursiveGetNullMapFromNullable(arg_else.column) : nullptr;

        /// If neither branch has NULLs, the result has no NULLs and does not need a null map.
        if (then_null_mask || else_null_mask)
        {
            ColumnsWithTypeAndName temporary_columns(
            {
                arg_cond,
                {
                    then_null_mask ? then_null_mask : DataTypeUInt8().createColumnConstWithDefaultValue(input_rows_count),
                    make_intrusive<DataTypeUInt8>(),
                    ""
                },
                {
                    else_null_mask ? else_null_mask : DataTypeUInt8().createColumnConstWithDefaultValue(input_rows_count),
                    make_intrusive<DataTypeUInt8>(),
                    ""
                }
            });

            result_null_mask = materializeColumnIfConst(executeImpl(temporary_columns, make_intrusive<DataTypeUInt8>(), input_rows_count));

            /// The NULLs of the branches may be not selected, then the result has no NULLs as well.
            if (const auto * result_null_mask_vector = typeid_cast<const ColumnUInt8 *>(result_null_mask.get()))
            {
                const auto & result_null_mask_data = result_null_mask_vector->getData();
                if (memoryIsZero(result_null_mask_data.data(), 0, result_null_mask_data.size()))
                    result_null_mask = nullptr;
            }
        }

        ColumnPtr result_nested_column;

        {
            ColumnsWithTypeAndName temporary_columns(
            {
                arg_cond,
                {
                    recursiveGetNestedColumnWithoutNullable(arg_then.column),
                    removeNullable(arg_then.type),
                    ""
                },
                {
                    recursiveGetNestedColumnWithoutNullable(arg_else.column),
                    removeNullable(arg_else.type),
                    ""
                }
            });

            result_nested_column = executeImpl(temporary_columns, removeNullable(result_type), temporary_columns.front().column->size());
        }

        if (!result_null_mask)
            return ColumnNullable::create(materializeColumnIfConst(result_nested_column));

        return ColumnNullable::create(materializeColumnIfConst(result_nested_column), result_null_mask);
    }

    [[nodiscard]] ColumnPtr executeForNullThenElse(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        const ColumnWithTypeAndName & arg_cond = arguments[0];
        const ColumnWithTypeAndName & arg_then = arguments[1];
        const ColumnWithTypeAndName & arg_else = arguments[2];

        bool then_is_null = arg_then.column->onlyNull();
        bool else_is_null = arg_else.column->onlyNull();

        if (!then_is_null && !else_is_null)
            return nullptr;

        if (then_is_null && else_is_null)
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        const ColumnUInt8 * cond_col = typeid_cast<const ColumnUInt8 *>(arg_cond.column.get());
        const ColumnConst * cond_const_col = checkAndGetColumnConst<ColumnVector<UInt8>>(arg_cond.column.get());

        /// If then is NULL, we create Nullable column with null mask OR-ed with condition.
        if (then_is_null)
        {
            ColumnPtr arg_else_column;
            /// In case when arg_else column type differs with result
            /// column type we should cast it to result type.
            if (removeNullable(arg_else.type)->getName() != removeNullable(result_type)->getName())
                arg_else_column = castForIf(arg_else, result_type);
            else
                arg_else_column = arg_else.column;

            if (cond_col)
            {
                arg_else_column = arg_else_column->convertToFullColumnIfConst();
                auto result_column = IColumn::mutate(std::move(arg_else_column));
                if (isColumnNullable(*result_column))
                {
                    assert_cast<ColumnNullable &>(*result_column).applyNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column));
                    return result_column;
                }
                if (auto * variant_column = typeid_cast<ColumnVariant *>(result_column.get()))
                {
                    variant_column->applyNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column).getData());
                    return result_column;
                }
                if (auto * dynamic_column = typeid_cast<ColumnDynamic *>(result_column.get()))
                {
                    dynamic_column->applyNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column).getData());
                    return result_column;
                }
                return ColumnNullable::create(materializeColumnIfConst(result_column), arg_cond.column);
            }
            if (cond_const_col)
            {
                if (cond_const_col->getValue<UInt8>())
                    return result_type->createColumn()->cloneResized(input_rows_count);
                return makeNullableColumnIfNot(arg_else_column);
            }
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of first argument of function {}. "
                "Must be ColumnUInt8 or ColumnConstUInt8.",
                arg_cond.column->getName(),
                getName());
        }

        /// If else is NULL, we create Nullable column with null mask OR-ed with negated condition.
        if (else_is_null)
        {
            ColumnPtr arg_then_column;
            /// In case when arg_then column type differs with result
            /// column type we should cast it to result type.
            if (removeNullable(arg_then.type)->getName() != removeNullable(result_type)->getName())
                arg_then_column = castForIf(arg_then, result_type);
            else
                arg_then_column = arg_then.column;

            if (cond_col)
            {
                arg_then_column = arg_then_column->convertToFullColumnIfConst();
                auto result_column = IColumn::mutate(std::move(arg_then_column));

                if (isColumnNullable(*result_column))
                {
                    assert_cast<ColumnNullable &>(*result_column).applyNegatedNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column));
                    return result_column;
                }
                if (auto * variant_column = typeid_cast<ColumnVariant *>(result_column.get()))
                {
                    variant_column->applyNegatedNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column).getData());
                    return result_column;
                }
                if (auto * dynamic_column = typeid_cast<ColumnDynamic *>(result_column.get()))
                {
                    dynamic_column->applyNegatedNullMap(assert_cast<const ColumnUInt8 &>(*arg_cond.column).getData());
                    return result_column;
                }

                size_t size = input_rows_count;
                const auto & null_map_data = cond_col->getData();

                auto negated_null_map = ColumnUInt8::create();
                auto & negated_null_map_data = negated_null_map->getData();
                negated_null_map_data.resize(size);

                for (size_t i = 0; i < size; ++i)
                    negated_null_map_data[i] = !null_map_data[i];

                return ColumnNullable::create(materializeColumnIfConst(result_column), std::move(negated_null_map));
            }
            if (cond_const_col)
            {
                if (cond_const_col->getValue<UInt8>())
                    return makeNullableColumnIfNot(arg_then_column);
                return result_type->createColumn()->cloneResized(input_rows_count);
            }
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of first argument of function {}. "
                "Must be ColumnUInt8 or ColumnConstUInt8.",
                arg_cond.column->getName(),
                getName());
        }

        return nullptr;
    }

    /// When `with_profile` is set, the execution of every lazily executed branch is measured and reported
    /// through `profile->argument_profiles`, so that the adaptive short-circuit heuristic learns how much
    /// the branches of this `if` cost. Without it, `enable_adaptive_short_circuit_lazy_execution` would
    /// never see the cost of a branch and could not revisit its decision.
    template <bool with_profile>
    static void executeShortCircuitArguments(ColumnsWithTypeAndName & arguments, FunctionExecutionProfile * profile)
    {
        int last_short_circuit_argument_index = checkShortCircuitArguments(arguments);
        if (last_short_circuit_argument_index == -1)
            return;

        /// The condition is never lazily executed, so it is not profiled.
        executeColumnIfNeeded(arguments[0]);

        auto argument_profile = [&] (size_t index) -> FunctionExecutionProfile *
        {
            if constexpr (with_profile)
            {
                if (checkAndGetShortCircuitArgument(arguments[index].column))
                {
                    profile->argument_profiles.emplace_back(index, FunctionExecutionProfile());
                    return &profile->argument_profiles.back().second;
                }
            }
            return nullptr;
        };

        /// Check if condition is const or null to not create full mask from it.
        if ((isColumnConst(*arguments[0].column) || arguments[0].column->onlyNull()) && !arguments[0].column->empty())
        {
            /// `onlyNull` columns (e.g. `Const(Nullable(Nothing))`) are treated as the false branch:
            /// `getBool` would throw on the dummy nested column, but `if(NULL, then, else)` returns `else`.
            const bool value = !arguments[0].column->onlyNull() && arguments[0].column->getBool(0);
            auto * then_profile = argument_profile(1);
            executeColumnIfNeeded(arguments[1], !value, then_profile);
            auto * else_profile = argument_profile(2);
            executeColumnIfNeeded(arguments[2], value, else_profile);
            return;
        }

        IColumn::Filter mask(arguments[0].column->size(), 1);
        auto mask_info = extractMask(mask, arguments[0].column);
        maskedExecute(arguments[1], mask, mask_info, argument_profile(1));
        inverseMask(mask, mask_info);
        maskedExecute(arguments[2], mask, mask_info, argument_profile(2));
    }

public:
    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    bool isShortCircuit(ShortCircuitSettings & settings, size_t /*number_of_arguments*/) const override
    {
        settings.arguments_with_disabled_lazy_execution.insert(0);
        settings.enable_lazy_execution_for_common_descendants_of_arguments = false;
        settings.force_enable_lazy_execution = false;
        return true;
    }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t /*number_of_arguments*/) const override { return {0}; }
    [[nodiscard]] bool canBeExecutedOnLowCardinalityDictionary() const override { return false; }

    /// `if(cond, then, else)` accepts UInt8 / Nullable(UInt8) / NULL for `cond`;
    /// the result is `leastSupertype{,OrVariant}(then, else)`. The Variant
    /// branch is selected by the `use_variant_when_no_common_type` setting.
    [[nodiscard]] String getSignatureString() const override
    {
        if (use_variant_when_no_common_type)
            return "(MaybeNullable(UInt8) | Nothing, T1, T2) -> leastSupertypeOrVariant(T1, T2)";
        return "(MaybeNullable(UInt8) | Nothing, T1, T2) -> leastSupertype(T1, T2)";
    }

    static void checkConditionArgType(const DataTypePtr & type)
    {
        if (!type->onlyNull())
        {
            if (type->isNullable())
            {
                checkConditionArgType(removeNullable(type));
                return;
            }
            if (!WhichDataType(type).isUInt8())
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of first argument (condition) of function if. "
                    "Must be UInt8.",
                    type->getName());
        }
    }

    /// Returns `LowCardinality(String)` or `LowCardinality(Nullable(String))` when both branches are constant strings
    /// (see `optimize_if_transform_const_strings_to_lowcardinality`), otherwise nullptr.
    [[nodiscard]] DataTypePtr tryGetLowCardinalityReturnType(const ColumnsWithTypeAndName & arguments) const
    {
        if (!use_low_cardinality_optimisation)
            return nullptr;

        // Some processing - for constant strings - for LowCardinality.
        // If the condition is constant too, the whole expression is constant and gets folded into a single
        // `Const(LowCardinality(String))` value. `LowCardinality` gives no benefit for a constant, and functions
        // that opt out of the default LowCardinality implementation (e.g. `arrayReduce`, `joinGet`,
        // `tupleElement`) expect their constant string arguments as `Const(String)`, so keep plain `String` then.
        /// The condition is not the only way for the result to be constant: when both branches carry the same
        /// constant value, `executeImpl` returns that column as is (see the `arg_then.column == arg_else.column`
        /// fast path below), so the result is constant regardless of the condition - e.g. in
        /// `WITH 'sum' AS f SELECT arrayReduce(if(number % 2, f, f), [1, 2, 3])`.
        /// A condition of type `Nullable(Nothing)` is always NULL, so `executeForConstAndNullableCondition`
        /// always returns the (constant) else branch - the result is constant even when the condition column
        /// is not (e.g. `materialize(NULL)`), so treat it as deciding the result too.
        auto const is_condition_constant = (arguments[0].column && isColumnConst(*arguments[0].column))
            || arguments[0].type->onlyNull();
        auto const are_branches_constant = arguments[1].column && arguments[2].column
            && isColumnConst(*arguments[1].column) && isColumnConst(*arguments[2].column);
        if (is_condition_constant || !are_branches_constant)
            return nullptr;

        DataTypePtr result_type;
        auto const is_string1 = isString(arguments[1].type);
        auto const is_string2 = isString(arguments[2].type);
        if (is_string1 && is_string2)
        {
            result_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        }
        else
        {
            // Still, might be a mix of (possibly nullable) strings and NULLs, e.g. `if(cond, 'a', NULL)`
            // or `if(cond, CAST('a' AS Nullable(String)), CAST('b' AS Nullable(String)))`.
            // Require at least one constant branch whose value is a non-NULL string: `if(cond, NULL, NULL)`
            // must keep `Nullable(Nothing)`, and a typed all-NULL case like
            // `if(cond, CAST(NULL AS Nullable(String)), NULL)` must keep plain `Nullable(String)` -
            // there is no dictionary-compression benefit when no actual string value exists.
            auto const is_nullable_string1 = arguments[1].type->isNullable() && isString(removeNullable(arguments[1].type));
            auto const is_nullable_string2 = arguments[2].type->isNullable() && isString(removeNullable(arguments[2].type));
            auto const is_string_like1 = is_string1 || is_nullable_string1;
            auto const is_string_like2 = is_string2 || is_nullable_string2;
            auto const is_null1 = arguments[1].type->onlyNull();
            auto const is_null2 = arguments[2].type->onlyNull();
            auto const has_string_value1 = is_string1 || (is_nullable_string1 && !arguments[1].column->isNullAt(0));
            auto const has_string_value2 = is_string2 || (is_nullable_string2 && !arguments[2].column->isNullAt(0));
            if ((is_string_like1 || is_null1) && (is_string_like2 || is_null2) && (has_string_value1 || has_string_value2))
                result_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()));
        }

        if (!result_type)
            return nullptr;

        /// Only compare the values once both branches are known to be (possibly nullable) strings or NULLs:
        /// materializing other constants, e.g. large arrays, as `Field` is expensive and may even throw.
        auto const are_branches_identical = arguments[1].type->equals(*arguments[2].type)
            && (*arguments[1].column)[0] == (*arguments[2].column)[0];
        if (are_branches_identical)
            return nullptr;

        return result_type;
    }

    /// The declarative signature cannot express `allow_lossy_numeric_supertype` (the `leastSupertype`
    /// type-function always uses the strict mode), so when that setting is enabled, compute the common
    /// type explicitly, mirroring the legacy implementation. Otherwise the signature stays authoritative.
    /// It also cannot express the `LowCardinality` result for constant string branches, which depends on
    /// the constness of the arguments.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// Validate the arguments in the same way regardless of the `LowCardinality` optimization.
        DataTypePtr common_type;
        if (!allow_lossy_numeric_supertype)
        {
            common_type = FunctionIfBase::getReturnTypeImpl(arguments);
        }
        else
        {
            DataTypes types;
            types.reserve(arguments.size());
            for (const auto & arg : arguments)
                types.push_back(arg.type);
            common_type = getReturnTypeImpl(types);
        }

        if (auto low_cardinality_type = tryGetLowCardinalityReturnType(arguments))
            return low_cardinality_type;

        return common_type;
    }

    /// Get result types by argument types. If the function does not apply to these arguments, throw an exception.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkConditionArgType(arguments[0]);

        if (use_variant_when_no_common_type)
            return getLeastSupertypeOrVariant(DataTypes{arguments[1], arguments[2]}, allow_lossy_numeric_supertype);

        return getLeastSupertype(DataTypes{arguments[1], arguments[2]}, allow_lossy_numeric_supertype);
    }

    /// The `LowCardinality(String)` result for constant string branches (see `tryGetLowCardinalityReturnType`):
    /// the dictionary holds the two branches, and the index of each row is chosen by the condition.
    /// Returns nullptr when the branches turned out not constant or the condition constant at execution time.
    [[nodiscard]] ColumnPtr executeForLowCardinalityResultImpl(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & arg_then = arguments[1];
        const auto & arg_else = arguments[2];
        if (!arg_then.column || !arg_else.column || !isColumnConst(*arg_then.column) || !isColumnConst(*arg_else.column))
            return nullptr;

        ColumnPtr cond_col = arguments[0].column->convertToFullColumnIfLowCardinality();
        if (isColumnConst(*cond_col) || cond_col->onlyNull())
            return nullptr;

        const ColumnUInt8 * cond_data_col = nullptr;
        /// A raw pointer rather than `std::optional<NullMapView>`: MemorySanitizer reported the uninitialized
        /// payload of an empty `std::optional` assigned here.
        const UInt8 * cond_null_map = nullptr;
        if (const auto * cond_nullable = checkAndGetColumn<ColumnNullable>(cond_col.get()))
        {
            cond_data_col = checkAndGetColumn<ColumnUInt8>(&cond_nullable->getNestedColumn());
            if (const auto * cond_null_map_column = cond_nullable->tryGetNullMapColumn())
                cond_null_map = cond_null_map_column->getData().data();
        }
        else
            cond_data_col = checkAndGetColumn<ColumnUInt8>(cond_col.get());

        if (!cond_data_col)
            return nullptr;

        const auto & low_cardinality_type = assert_cast<const DataTypeLowCardinality &>(*result_type);
        const auto & dictionary_type = low_cardinality_type.getDictionaryType();

        /// First, whether each row takes the `then` branch.
        auto indexes = ColumnUInt8::create(input_rows_count);
        UInt8 * __restrict res = indexes->getData().data();
        const UInt8 * __restrict cond = cond_data_col->getData().data();
        if (cond_null_map)
        {
            const UInt8 * __restrict null_map = cond_null_map;
            for (size_t i = 0; i < input_rows_count; ++i)
                res[i] = (cond[i] != 0) & (null_map[i] == 0);
        }
        else
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                res[i] = cond[i] != 0;
        }

        /// The dictionary holds only the branches that some row takes (see `LowCardinalityOfKnownValues`).
        const bool has_then = input_rows_count && memchr(res, 1, input_rows_count) != nullptr;
        const bool has_else = input_rows_count && memchr(res, 0, input_rows_count) != nullptr;

        auto values = dictionary_type->createColumn();
        for (const auto & [arg, is_taken] : {std::pair{&arg_then, has_then}, std::pair{&arg_else, has_else}})
        {
            if (!is_taken)
                continue;
            auto value = castColumn(*arg, dictionary_type);
            values->insertFrom(assert_cast<const ColumnConst &>(*value).getDataColumn(), 0);
        }
        LowCardinalityOfKnownValues known_values(low_cardinality_type, *values);
        /// The dictionary has at most four values: the default value, NULL and the two branches.
        size_t num_taken = 0;
        const UInt8 then_index = has_then ? static_cast<UInt8>(known_values.positions[num_taken]) : 0;
        if (has_then)
            ++num_taken;
        const UInt8 else_index = has_else ? static_cast<UInt8>(known_values.positions[num_taken]) : 0;

        for (size_t i = 0; i < input_rows_count; ++i)
            res[i] = res[i] ? then_index : else_index;

        return ColumnLowCardinality::create(MutableColumnPtr(std::move(known_values.dictionary)), MutableColumnPtr(std::move(indexes)), /*is_shared=*/false);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName arguments = args;
        executeShortCircuitArguments<false>(arguments, nullptr);
        return executeWithPreparedArguments(arguments, result_type, input_rows_count);
    }

    ColumnPtr executeImplWithProfile(
        const ColumnsWithTypeAndName & args,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        FunctionExecutionProfile * profile) const override
    {
        if (!profile)
            return executeImpl(args, result_type, input_rows_count);

        /// Creating a `Stopwatch` costs a `clock_gettime`, so it is only done when profiling is requested.
        Stopwatch watch;
        ColumnsWithTypeAndName arguments = args;
        executeShortCircuitArguments<true>(arguments, profile);
        auto res = executeWithPreparedArguments(arguments, result_type, input_rows_count);
        profile->executed_rows = input_rows_count;
        profile->execution_elapsed = watch.elapsed();
        return res;
    }

    ColumnPtr executeWithPreparedArguments(
        ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        ColumnPtr res = executeForConstAndNullableCondition(arguments, result_type, input_rows_count);
        if (!res)
            res = executeForNullThenElse(arguments, result_type, input_rows_count);
        if (!res)
            res = executeForNullableThenElse(arguments, result_type, input_rows_count);
        if (res)
            return res;

        const ColumnWithTypeAndName & arg_cond = arguments[0];
        const ColumnWithTypeAndName & arg_then = arguments[1];
        const ColumnWithTypeAndName & arg_else = arguments[2];

        /// A case for identical then and else (pointers are the same).
        if (arg_then.column.get() == arg_else.column.get())
        {
            /// Just point result to them.
            return arg_then.column;
        }

        const ColumnUInt8 * cond_col = typeid_cast<const ColumnUInt8 *>(arg_cond.column.get());
        const ColumnConst * cond_const_col = checkAndGetColumnConst<ColumnVector<UInt8>>(arg_cond.column.get());
        ColumnPtr materialized_cond_col;

        if (cond_const_col)
        {
            UInt8 value = cond_const_col->getValue<UInt8>();
            const ColumnWithTypeAndName & arg = value ? arg_then : arg_else;
            if (arg.type->equals(*result_type))
                return arg.column;
            return castForIf(arg, result_type);
        }

        if (!cond_col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}. "
                "Must be ColumnUInt8 or ColumnConstUInt8.", arg_cond.column->getName(), getName());

        /// If result is Variant, always use generic implementation.
        /// Using typed implementations may lead to incorrect result column type when
        /// resulting Variant is created by use_variant_when_no_common_type.
        if (isVariant(result_type))
            return executeGeneric(cond_col, arguments, result_type, input_rows_count);

        auto call = [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using T0 = typename Types::LeftType;
            using T1 = typename Types::RightType;

            /// A pair of different types with a 512-bit type has no kernel of its own: there would be many of them
            /// for the types that are rarely used. The generic implementation converts both branches to the result type.
            if constexpr (!std::is_same_v<T0, T1> && (sizeof(T0) == sizeof(Int512) || sizeof(T1) == sizeof(Int512)))
            {
                return false;
            }
            else
            {
                res = executeTyped<T0, T1>(cond_col, arguments, result_type, input_rows_count);
                return res != nullptr;
            }
        };

        DataTypePtr left_type = arg_then.type;
        DataTypePtr right_type = arg_else.type;

        const auto * left_array = checkAndGetDataType<DataTypeArray>(arg_then.type.get());
        const auto * right_array = checkAndGetDataType<DataTypeArray>(arg_else.type.get());

        if (left_array)
            left_type = left_array->getNestedType();

        if (right_array)
            right_type = right_array->getNestedType();

        /// The typed implementations below select the values as they are stored. In two cases the arguments are converted
        /// to the type of the result first, and then the implementation for two arguments of the same type does the rest:
        /// - Decimals with different scales, in arrays or not: their values cannot be selected as they are stored.
        /// - Arrays of numbers that are stored differently (`Array(UInt8)` and `Array(Int32)`). The loops over arrays
        ///   are compiled for every type, and not for every pair of types: it would be a lot of code for a rare case.
        const bool different_scales = isDecimal(left_type) && isDecimal(right_type) && getDecimalScale(*left_type) != getDecimalScale(*right_type);

        bool convert_to_result_type = false;
        if (left_array && right_array)
        {
            /// The types that `callOnBasicTypes` below dispatches.
            auto is_basic_type = [](const DataTypePtr & type) { return isNumber(type) || isEnum(type); };

            convert_to_result_type = isArray(result_type) && is_basic_type(left_type) && is_basic_type(right_type)
                && (left_type->getTypeId() != right_type->getTypeId() || different_scales);
        }
        else if (!left_array && !right_array)
        {
            convert_to_result_type = isDecimal(result_type) && different_scales;
        }

        if (convert_to_result_type)
        {
            arguments[1] = ColumnWithTypeAndName(castColumn(arg_then, result_type), result_type, arg_then.name);
            arguments[2] = ColumnWithTypeAndName(castColumn(arg_else, result_type), result_type, arg_else.name);

            left_type = left_array ? assert_cast<const DataTypeArray &>(*result_type).getNestedType() : result_type;
            right_type = left_type;
        }

        /// Special case when one column is Integer and another is UInt64 that can be actually Int64.
        /// The result type for this case is Int64 and we need to change UInt64 type to Int64
        /// so the NumberTraits::ResultOfIf will return Int64 instead if Int128.
        bool uint64_to_int64 = false;
        if (isNativeInteger(left_type) && isUInt64ThatCanBeInt64(right_type))
        {
            right_type = make_intrusive<DataTypeInt64>();
            uint64_to_int64 = true;
        }
        else if (isNativeInteger(right_type) && isUInt64ThatCanBeInt64(left_type))
        {
            left_type = make_intrusive<DataTypeInt64>();
            uint64_to_int64 = true;
        }

        /// When the result type is Int64 but we have UInt64 and Int32 arguments,
        /// the canUnsignedBeSigned flag on UInt64 type may have been lost during query plan transformations.
        /// In this case, we use executeGenericWithType which casts both columns to the expected result type.
        /// See issue #70017.
        bool left_is_uint64 = WhichDataType(left_type).isUInt64();
        bool right_is_uint64 = WhichDataType(right_type).isUInt64();
        bool result_type_is_int64 = WhichDataType(removeNullable(result_type)).isInt64();
        if (result_type_is_int64 && (left_is_uint64 || right_is_uint64) && !uint64_to_int64)
        {
            /// Cast both columns to Int64 using the pre-computed result type
            return executeGenericWithType(cond_col, arguments, input_rows_count, removeNullable(result_type));
        }

        TypeIndex left_id = left_type->getTypeId();
        TypeIndex right_id = right_type->getTypeId();

        /// TODO optimize for map type
        /// TODO optimize for nullable type
        if (callOnBasicTypes<true, true, true, false>(left_id, right_id, call))
            return res;

        res = executeTyped<UUID, UUID>(cond_col, arguments, result_type, input_rows_count);
        if (!res)
            res = executeString(cond_col, arguments, result_type);
        if (!res)
            res = executeGenericArray(cond_col, arguments, result_type);
        if (!res)
            res = executeTuple(arguments, result_type, input_rows_count);
        if (!res)
            res = executeMap(arguments, result_type, input_rows_count);
        if (!res)
            return executeGeneric(cond_col, arguments, result_type, input_rows_count);

        return res;
    }

    [[nodiscard]] ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        const ColumnWithTypeAndName & arg_cond = arguments[0];
        if (!arg_cond.column || !isColumnConst(*arg_cond.column))
            return {};

        const ColumnConst * cond_const_col = checkAndGetColumnConst<ColumnVector<UInt8>>(arg_cond.column.get());
        if (!cond_const_col)
            return {};

        bool condition_value = cond_const_col->getValue<UInt8>();

        const ColumnWithTypeAndName & arg_then = arguments[1];
        const ColumnWithTypeAndName & arg_else = arguments[2];
        const ColumnWithTypeAndName & potential_const_column = condition_value ? arg_then : arg_else;

        if (!potential_const_column.column || !isColumnConst(*potential_const_column.column))
            return {};

        /// This function gets the arguments with `LowCardinality`, `executeImpl` without it.
        ColumnWithTypeAndName branch = potential_const_column;
        branch.column = recursiveRemoveLowCardinality(branch.column);
        branch.type = recursiveRemoveLowCardinality(branch.type);

        auto result = castForIf(branch, result_type);
        if (!isColumnConst(*result))
            return {};

        return result;
    }
};

}

REGISTER_FUNCTION(If)
{
    FunctionDocumentation::Description description = R"(
Performs conditional branching.

- If the condition `cond` evaluates to a non-zero value, the function returns the result of the expression `then`.
- If `cond` evaluates to zero or NULL, the result of the `else` expression is returned.

The setting [`short_circuit_function_evaluation`](/reference/settings/session-settings/short-circuit-function-evaluation#short_circuit_function_evaluation) controls whether short-circuit evaluation is used.

If enabled, the `then` expression is evaluated only on rows where `cond` is true and the `else` expression where `cond` is false.

For example, with short-circuit evaluation, no division-by-zero exception is thrown when executing the following query:

```sql
SELECT if(number = 0, 0, intDiv(42, number)) FROM numbers(10)
```

`then` and `else` must be of a similar type.
)";
    FunctionDocumentation::Syntax syntax = "if(cond, then, else)";
    FunctionDocumentation::Arguments arguments = {
        {"cond", "The evaluated condition.", {"UInt8", "Nullable(UInt8)", "NULL"}},
        {"then", "The expression returned if `cond` is true.", {}},
        {"else", "The expression returned if `cond` is false or `NULL`.", {}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The result of either the `then` or `else` expressions, depending on condition `cond`."};
    FunctionDocumentation::Examples examples = {
        {"Example usage", R"(
SELECT if(1, 2 + 2, 2 + 6) AS res;
)",
    R"(
┌─res─┐
│   4 │
└─────┘
)"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Conditional;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIf>(documentation, FunctionFactory::Case::Insensitive);
}

FunctionOverloadResolverPtr createInternalFunctionIfOverloadResolver(bool use_variant_as_common_type, bool allow_lossy_numeric_supertype, bool use_low_cardinality_optimisation)
{
    return std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionIf>(use_variant_as_common_type, allow_lossy_numeric_supertype, use_low_cardinality_optimisation));
}

}

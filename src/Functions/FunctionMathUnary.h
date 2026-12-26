#pragma once

#include <Core/callOnTypeIndex.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Columns/ColumnDecimal.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>

#include "config.h"

/** FastOps is a fast vector math library from Mikhail Parakhin, https://www.linkedin.com/in/mikhail-parakhin/
  * Enabled by default.
  */
#if USE_FASTOPS
#    include <fastops/fastops.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
}


template <typename Impl>
class FunctionMathUnary final : public IFunction
{
public:
    static constexpr auto name = Impl::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionMathUnary>(); }

private:
    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// `Float32`/`Float64` keep their precision unless `always_returns_float64`; other `Number` types, including `BFloat16`, become `Float64`.
        if constexpr (Impl::always_returns_float64)
            return "(Number) -> Float64";
        else
            return R"sig(("Float32") -> "Float32" OR ("Float64") -> "Float64" OR (Number) -> Float64)sig";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto & argument = arguments.front();

        if (!isNumber(argument))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}",
                argument->getName(),
                getName());

        /// Integers are converted to Float64.
        if (Impl::always_returns_float64 || !isNativeFloat(argument))
            return make_intrusive<DataTypeFloat64>();
        return argument;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return Impl::always_returns_float64 ? make_intrusive<DataTypeFloat64>() : nullptr;
    }

    /// Impls whose kernel reads `src` after it has already written `dst` cannot run in place.
    static constexpr bool impl_reads_src_after_writing_dst = []
    {
        if constexpr (requires { Impl::reads_src_after_writing_dst; })
            return Impl::reads_src_after_writing_dst;
        else
            return false;
    }();

    template <typename T, typename ReturnType>
    static void executeInIterations(const T * src_data, ReturnType * dst_data, size_t size)
    {
        if constexpr (Impl::rows_per_iteration == 0)
        {
            /// Process all data as a whole and use FastOps implementation

            /// If the argument is integer, convert to Float64 beforehand
            if constexpr (!is_floating_point<T>)
            {
                PODArray<Float64> tmp_vec(size);
                for (size_t i = 0; i < size; ++i)
                    tmp_vec[i] = static_cast<Float64>(src_data[i]);

                Impl::execute(tmp_vec.data(), size, dst_data);
            }
            else
            {
                Impl::execute(src_data, size, dst_data);
            }
        }
        else
        {
            const size_t rows_remaining = size % Impl::rows_per_iteration;
            const size_t rows_size = size - rows_remaining;

            /// When rows_per_iteration == 1, the loop body is a scalar libm call (or an inlined
            /// implementation like `preciseExp10` that itself calls libm), so unrolling cannot
            /// overlap iterations and only bloats the code. Removing this pragma made `exp10`
            /// 19-23% slower in the CI performance tests on m7i (Sapphire Rapids) with clang 22,
            /// while a Zen 5 machine showed no difference with the same binaries.
            /// The 64-byte alignment keeps the loop in one uop cache window: with the default 32-byte one, the loop of
            /// `exp10` could span two windows depending on the layout, which made it 45% slower on Sapphire Rapids.
            if constexpr (Impl::vectorize_loop)
            {
#pragma clang loop unroll(disable)
                [[clang::code_align(64)]] for (size_t i = 0; i < rows_size; i += Impl::rows_per_iteration)
                    Impl::execute(&src_data[i], &dst_data[i]);
            }
            else
            {
#pragma clang loop vectorize_width(1) interleave_count(2) unroll(disable)
                [[clang::code_align(64)]] for (size_t i = 0; i < rows_size; i += Impl::rows_per_iteration)
                    Impl::execute(&src_data[i], &dst_data[i]);
            }

            if (rows_remaining != 0)
            {
                T src_remaining[Impl::rows_per_iteration];
                memcpy(src_remaining, &src_data[rows_size], rows_remaining * sizeof(T));
                memset(src_remaining + rows_remaining, 0, (Impl::rows_per_iteration - rows_remaining) * sizeof(T));
                ReturnType dst_remaining[Impl::rows_per_iteration];

                Impl::execute(src_remaining, dst_remaining);

                if constexpr (is_big_int_v<T> || std::is_same_v<T, Decimal256> || std::is_same_v<T, Decimal512>)
                    for (size_t i = 0; i < rows_remaining; ++i)
                        dst_data[rows_size + i] = dst_remaining[i];
                else
                    memcpy(&dst_data[rows_size], dst_remaining, rows_remaining * sizeof(ReturnType));
            }
        }
    }

    template <typename T, typename ReturnType>
    static constexpr bool convertArgumentsFirst()
    {
        if constexpr (requires { Impl::convert_arguments_first; })
            return Impl::convert_arguments_first && std::is_same_v<ReturnType, Float64> && !std::is_same_v<T, Float64>
                && std::is_arithmetic_v<T>;
        else
            return false;
    }

    template <typename T, typename ReturnType>
    static ColumnPtr execute(const ColumnVector<T> * col, size_t input_rows_count)
    {
        const auto & src_data = col->getData();

        auto dst = ColumnVector<ReturnType>::create();
        auto & dst_data = dst->getData();
        dst_data.resize(input_rows_count);

        if constexpr (convertArgumentsFirst<T, ReturnType>())
        {
            /// Convert the whole column first and call the function in place. Converting in the loop around the
            /// call leaves the conversion of every row on the path into the call, because clang 23 does not
            /// vectorize that loop (clang 22 did): `tan(number)` became 9-20% slower on x86.
            for (size_t i = 0; i < input_rows_count; ++i)
                dst_data[i] = static_cast<Float64>(src_data[i]);

            executeInIterations(dst_data.data(), dst_data.data(), input_rows_count);
        }
        else
        {
            executeInIterations(src_data.data(), dst_data.data(), input_rows_count);
        }

        return dst;
    }

    template <typename T, typename ReturnType>
    static ColumnPtr execute(const ColumnDecimal<T> * col, size_t input_rows_count)
    {
        const auto & src_data = col->getData();
        UInt32 scale = col->getScale();

        auto dst = ColumnVector<ReturnType>::create();
        auto & dst_data = dst->getData();
        dst_data.resize(input_rows_count);

        if constexpr (impl_reads_src_after_writing_dst)
        {
            PODArray<ReturnType> converted(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
                converted[i] = DecimalUtils::convertTo<ReturnType>(src_data[i], scale);

            executeInIterations(converted.data(), dst_data.data(), input_rows_count);
        }
        else
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                dst_data[i] = DecimalUtils::convertTo<ReturnType>(src_data[i], scale);

            executeInIterations(dst_data.data(), dst_data.data(), input_rows_count);
        }

        return dst;
    }

    template <typename T>
    static constexpr bool is_512_bit = std::is_same_v<T, UInt512> || std::is_same_v<T, Int512> || std::is_same_v<T, Decimal512>;

    /// The arguments of the 512-bit types are converted to `Float64` (the type of the result for them anyway) and
    /// processed apart from the dispatch over the other argument types in `executeImpl`. This keeps the loops of the
    /// other types in `executeImpl` as they are without the 512-bit types: when it held three more loops, the loops
    /// of the other types moved, and `exp10(number)` became 1.4 times slower on x86 with the same instructions.
    [[gnu::noinline]] static ColumnPtr executeOn512BitArgument(const IColumn & column, size_t input_rows_count)
    {
        auto dst = ColumnVector<Float64>::create(input_rows_count);
        auto & dst_data = dst->getData();

        /// The arguments are converted into the result, unless the kernel reads its arguments after writing the
        /// result, see `ReadsSrcAfterWritingDst`: then they need a buffer of their own, as for `Decimal` arguments.
        PODArray<Float64> converted;
        Float64 * args = dst_data.data();
        if constexpr (impl_reads_src_after_writing_dst)
        {
            converted.resize(input_rows_count);
            args = converted.data();
        }

        if (const auto * col_uint = checkAndGetColumn<ColumnVector<UInt512>>(&column))
        {
            const auto & src_data = col_uint->getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                args[i] = static_cast<Float64>(src_data[i]);
        }
        else if (const auto * col_int = checkAndGetColumn<ColumnVector<Int512>>(&column))
        {
            const auto & src_data = col_int->getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                args[i] = static_cast<Float64>(src_data[i]);
        }
        else if (const auto * col_decimal = checkAndGetColumn<ColumnDecimal<Decimal512>>(&column))
        {
            const auto & src_data = col_decimal->getData();
            UInt32 scale = col_decimal->getScale();
            for (size_t i = 0; i < input_rows_count; ++i)
                args[i] = DecimalUtils::convertTo<Float64>(src_data[i], scale);
        }
        else
            return nullptr;

        executeInIterations(args, dst_data.data(), input_rows_count);
        return dst;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnWithTypeAndName & col = arguments[0];
        ColumnPtr res;

        WhichDataType which(col.type);
        if (which.isUInt512() || which.isInt512() || which.isDecimal512())
            res = executeOn512BitArgument(*col.column, input_rows_count);

        auto call = [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using Type = typename Types::RightType;
            using ReturnType = std::conditional_t<Impl::always_returns_float64 || !is_floating_point<Type>, Float64, Type>;
            using ColVecType = ColumnVectorOrDecimal<Type>;

            if constexpr (is_512_bit<Type>)
                return false;
            else
            {
                const auto col_vec = checkAndGetColumn<ColVecType>(col.column.get());
                if (col_vec == nullptr)
                    return false;
                return (res = execute<Type, ReturnType>(col_vec, input_rows_count)) != nullptr;
            }
        };

        if (!res && !callOnBasicType<void, true, true, true, false>(col.type->getTypeId(), call))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument of function {}",
                col.column->getName(),
                getName());

        return res;
    }
};


/// `inline_function` is for functions whose body the compiler sees (`preciseExp10`, `sqrt`, `degrees`, `radians`):
/// their loops vectorize or fold on integer arguments (`exp10` of a `UInt64` is a comparison with 308), so the
/// arguments must not be converted to `Float64` beforehand.
template <typename Name, Float64(Function)(Float64), bool inline_function = false>
struct UnaryFunctionVectorized
{
    static constexpr auto name = Name::name;
    static constexpr auto rows_per_iteration = 1;
    static constexpr bool always_returns_float64 = true;
    static constexpr bool convert_arguments_first = !inline_function;
    static constexpr bool vectorize_loop = inline_function;

    template <typename T>
    static void execute(const T * src, Float64 * dst)
    {
        *dst = Function(static_cast<Float64>(*src));
    }
};


/// Whole-column vectorized unary math impl over a `void (const double *, size_t, double *)` kernel.
/// Always returns Float64, matching the historical behavior of these functions.
/// `ReadsSrcAfterWritingDst` must be set for kernels that re-read `src` after writing `dst`
/// (e.g. the `libm` fallback in `FastTrig`); it makes the callers keep the source in a buffer
/// separate from the destination instead of running the kernel in place.
template <typename Name, void (*Kernel)(const double *, size_t, double *), bool ReadsSrcAfterWritingDst = false>
struct VectorizedFloat64Impl
{
    static constexpr auto name = Name::name;
    static constexpr auto rows_per_iteration = 0;
    static constexpr bool always_returns_float64 = true;
    static constexpr bool reads_src_after_writing_dst = ReadsSrcAfterWritingDst;

    /// No `__restrict`: in-place-capable kernels are called with `src == dst` on the Decimal path.
    template <typename T>
    static void execute(const T * src, size_t size, Float64 * dst)
    {
        if constexpr (std::is_same_v<T, Float64>)
        {
            Kernel(src, size, dst);
        }
        else if constexpr (ReadsSrcAfterWritingDst)
        {
            /// Integer inputs already arrive as Float64, so this only runs for Float32/BFloat16 columns.
            /// The kernel re-reads `src` after writing `dst`, so the promoted values must live in a
            /// buffer separate from `dst`.
            PODArray<Float64> promoted(size);
            for (size_t i = 0; i < size; ++i)
                promoted[i] = static_cast<Float64>(src[i]);
            Kernel(promoted.data(), size, dst);
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                dst[i] = static_cast<Float64>(src[i]);
            Kernel(dst, size, dst);
        }
    }
};

}

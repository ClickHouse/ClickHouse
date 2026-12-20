#include <base/lgamma_r.h>
#include <Functions/FunctionMathUnary.h>
#include <Functions/FunctionFactory.h>

#if defined(OS_DARWIN)
extern "C"
{
    double lgamma_r(double x, int * signgamp);
}
#endif

namespace DB
{
namespace
{

/// Use wrapper and use lgamma_r version because std::lgamma is not threadsafe.
Float64 lgamma_wrapper(Float64 arg)
{
    if (arg < 0 && arg == std::floor(arg))
        return std::numeric_limits<Float64>::quiet_NaN();

    int signp = 0;
    return lgamma_r(arg, &signp);
}

/// For 8 <= x < 2^58, musl's `lgamma_r` returns (x - 0.5) * (log(x) - 1) + w(1 / x), w a polynomial of degree 6.
/// The same coefficients and operations in the same order (no floating-point contraction in the build) give the
/// same bits, so this is used only where `lgamma_r` is musl's.
#if defined(USE_MUSL)
struct LGammaImpl
{
    static constexpr auto name = "lgamma";
    static constexpr auto rows_per_iteration = 0;
    static constexpr bool always_returns_float64 = true;
    static constexpr bool convert_arguments_first = true;

    static bool isStirlingArgument(Float64 x) { return x >= 8.0 && x < 0x1p58; }

    template <typename T>
    static void execute(const T * src, size_t size, Float64 * dst)
    {
        static constexpr Float64 w0 = 4.18938533204672725052e-01;
        static constexpr Float64 w1 = 8.33333333333329678849e-02;
        static constexpr Float64 w2 = -2.77777777728775536470e-03;
        static constexpr Float64 w3 = 7.93650558643019558500e-04;
        static constexpr Float64 w4 = -5.95187557450339963135e-04;
        static constexpr Float64 w5 = 8.36339918996282139126e-04;
        static constexpr Float64 w6 = -1.63092934096575273989e-03;

        static constexpr size_t block_size = 256;
        static_assert(block_size <= 256, "row numbers in a block are stored as UInt8");
        Float64 results[block_size];
        Float64 args[block_size];
        Float64 other_args[block_size];
        UInt8 rows_of_args[block_size];
        UInt8 rows_of_other_args[block_size];

        auto stirling = [](Float64 x, Float64 log_x)
        {
            const Float64 z = 1.0 / x;
            const Float64 y = z * z;
            const Float64 w = w0 + z * (w1 + y * (w2 + y * (w3 + y * (w4 + y * (w5 + y * w6)))));
            return (x - 0.5) * (log_x - 1.0) + w;
        };

        for (size_t begin = 0; begin < size; begin += block_size)
        {
            const size_t rows = std::min(block_size, size - begin);

            size_t num_args = 0;
            for (size_t i = 0; i < rows; ++i)
                num_args += isStirlingArgument(static_cast<Float64>(src[begin + i]));

            /// With less than a third of the arguments in the range, splitting the block costs more than the formula saves.
            if (num_args * 3 < rows)
            {
#pragma clang loop unroll(disable)
                for (size_t i = 0; i < rows; ++i)
                    dst[begin + i] = lgamma_wrapper(static_cast<Float64>(src[begin + i]));
                continue;
            }

            if (num_args == rows)
            {
                /// `src` and `dst` can be the same array, so `dst` is written only after the block is read.
#pragma clang loop unroll(disable)
                for (size_t i = 0; i < rows; ++i)
                    results[i] = std::log(static_cast<Float64>(src[begin + i]));

                for (size_t i = 0; i < rows; ++i)
                    results[i] = stirling(static_cast<Float64>(src[begin + i]), results[i]);

                memcpy(&dst[begin], results, rows * sizeof(Float64));
                continue;
            }

            /// Split the block. As above, all of it is read before `dst` is written.
            num_args = 0;
            size_t num_other_args = 0;
            for (size_t i = 0; i < rows; ++i)
            {
                const Float64 x = static_cast<Float64>(src[begin + i]);
                const bool is_stirling_argument = isStirlingArgument(x);
                args[num_args] = x;
                rows_of_args[num_args] = static_cast<UInt8>(i);
                num_args += is_stirling_argument;
                other_args[num_other_args] = x;
                rows_of_other_args[num_other_args] = static_cast<UInt8>(i);
                num_other_args += !is_stirling_argument;
            }

#pragma clang loop unroll(disable)
            for (size_t j = 0; j < num_other_args; ++j)
                dst[begin + rows_of_other_args[j]] = lgamma_wrapper(other_args[j]);

#pragma clang loop unroll(disable)
            for (size_t j = 0; j < num_args; ++j)
                results[j] = std::log(args[j]);

            for (size_t j = 0; j < num_args; ++j)
                results[j] = stirling(args[j], results[j]);

            for (size_t j = 0; j < num_args; ++j)
                dst[begin + rows_of_args[j]] = results[j];
        }
    }
};

using FunctionLGamma = FunctionMathUnary<LGammaImpl>;
#else
struct LGammaName { static constexpr auto name = "lgamma"; };
using FunctionLGamma = FunctionMathUnary<UnaryFunctionVectorized<LGammaName, lgamma_wrapper>>;
#endif

}

REGISTER_FUNCTION(LGamma)
{
    FunctionDocumentation::Description description = R"(
Returns the logarithm of the gamma function.
)";
    FunctionDocumentation::Syntax syntax = "lgamma(x)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "The number for which to compute the logarithm of the gamma function.", {"(U)Int*", "Float*", "Decimal*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the logarithm of the gamma function of `x`.", {"Float*"}};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT lgamma(5);", "3.1780538303479458"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Mathematical;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionLGamma>(documentation);
}

}

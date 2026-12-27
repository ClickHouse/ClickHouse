#include <Functions/FunctionFactory.h>
#include <Functions/FunctionMathBinaryFloat64.h>

#include <boost/math/distributions/students_t.hpp>
#include <boost/math/special_functions/gamma.hpp>

#include <cmath>
#include <limits>
#include <numbers>

namespace DB
{
namespace
{

/// The function is evaluated per row, so a single bad value must not abort the query. Under this
/// policy Boost returns NaN instead of throwing, which is what the t-test aggregate functions also
/// return for a degenerate sample: zero, negative and NaN degrees of freedom all give NaN.
using NoThrowPolicy = boost::math::policies::policy<
    boost::math::policies::domain_error<boost::math::policies::ignore_error>,
    boost::math::policies::pole_error<boost::math::policies::ignore_error>,
    boost::math::policies::overflow_error<boost::math::policies::ignore_error>,
    boost::math::policies::evaluation_error<boost::math::policies::ignore_error>>;

/// Below this value of `z = df / (df + x^2)` the far-tail branch of Boost would lose the value: Boost
/// computes `z` from `x * x`, which overflows to infinity for large `x`, and `z` itself underflows to
/// zero (or to a subnormal number) for small `df`. Here the leading term of the series of the
/// incomplete beta function is exact to double precision, because the next term is relatively `O(z)`.
constexpr Float64 far_tail_threshold = 1e-280;

Float64 studentTCDF(Float64 x, Float64 degrees_of_freedom)
{
    if (std::isnan(x) || std::isnan(degrees_of_freedom) || !(degrees_of_freedom > 0))
        return std::numeric_limits<Float64>::quiet_NaN();

    /// With one degree of freedom the distribution is Cauchy. Boost evaluates it through `1 - z` in
    /// the incomplete beta function, which loses precision near zero and returns exactly 0.5 for
    /// `|x| < 1e-9`. The closed form `0.5 + atan(x) / pi` is accurate everywhere when written as
    /// `atan2(1, -x) / pi`, which also avoids the cancellation in the tails.
    if (degrees_of_freedom == 1)
        return std::atan2(1.0, -x) / std::numbers::pi;

    const Float64 abs_x = std::abs(x);
    if (std::isfinite(degrees_of_freedom) && !std::isinf(abs_x) && abs_x > std::sqrt(degrees_of_freedom))
    {
        /// `z = df / (df + x^2) = r^2 / (1 + r^2)`, where `r = sqrt(df) / |x| < 1`.
        const Float64 r = std::sqrt(degrees_of_freedom) / abs_x;
        if (r * r < far_tail_threshold)
        {
            /// P(T <= -|x|) = I_z(df / 2, 1 / 2) / 2, and for small `z`
            /// I_z(a, b) = z^a / (a * B(a, b)) * (1 + O(z)). `log z` is computed from logarithms so
            /// that neither `x^2` nor `z` has to be representable.
            ///
            /// The normalization is evaluated as `a * B(a, 1/2) = sqrt(pi) * Gamma(a + 1) / Gamma(a + 1/2)`
            /// through the ratio of gamma functions instead of separate log-gamma terms: those overflow
            /// for huge `df` (giving `inf - inf`), and `log a` is undefined when `df / 2` underflows to
            /// zero for the smallest subnormal `df`. For the same reason `a * log z` is computed as
            /// `df * log z / 2`.
            const Float64 a = degrees_of_freedom / 2;
            const Float64 log_z = std::log(degrees_of_freedom) - 2 * std::log(abs_x);
            /// Gamma(a + 1/2) / Gamma(a + 1), which lies in (0, sqrt(pi)] for a >= 0.
            const Float64 gamma_ratio = boost::math::tgamma_delta_ratio(a + 0.5, 0.5, NoThrowPolicy());
            const Float64 tail
                = std::exp(degrees_of_freedom * log_z / 2 + std::log(gamma_ratio) - std::log(std::numbers::pi) / 2) / 2;
            return x < 0 ? tail : 1 - tail;
        }
    }

    boost::math::students_t_distribution<Float64, NoThrowPolicy> distribution(degrees_of_freedom);
    return boost::math::cdf(distribution, x);
}

struct StudentTCDFName { static constexpr auto name = "studentTCDF"; };
using FunctionStudentTCDF = FunctionMathBinaryFloat64<BinaryFunctionVectorized<StudentTCDFName, studentTCDF>>;

}

REGISTER_FUNCTION(StudentTCDF)
{
    FunctionDocumentation::Description description = R"(
Returns the cumulative distribution function of Student's t-distribution with `df` degrees of freedom evaluated at `x`, that is, the probability that a t-distributed random variable takes a value not greater than `x`.

The t-test aggregate functions derive the statistic and the degrees of freedom from the sample themselves. This function instead evaluates the distribution directly, which makes it possible to obtain a p-value for a statistic that was computed elsewhere — for example by a weighted test, whose degrees of freedom are not whole numbers.

`df` may be any positive real number, not only an integer. As `df` grows the distribution approaches the standard normal one, so `studentTCDF(x, df)` approaches `(1 + erf(x / sqrt(2))) / 2`.

**See Also**

- [Student's t-distribution](https://en.wikipedia.org/wiki/Student%27s_t-distribution)
- [studentTTestOneSample function](/reference/functions/aggregate-functions/studentTTestOneSample)
)";
    FunctionDocumentation::Syntax syntax = "studentTCDF(x, df)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "The value at which to evaluate the distribution.", {"(U)Int8/16/32/64", "Float*", "BFloat16", "Decimal*"}},
        {"df", "Degrees of freedom. Any positive real number; `NaN` is returned otherwise.", {"(U)Int8/16/32/64", "Float*", "BFloat16", "Decimal*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the probability that a Student t-distributed random variable with `df` degrees of freedom is not greater than `x`, or `NaN` if `df` is not positive", {"Float64"}};
    FunctionDocumentation::Examples examples = {
        {
            "Two-tailed p-value for a t-statistic with fractional degrees of freedom",
            "SELECT 2 * studentTCDF(-abs(2.1), 12.75)",
            "0.056219619193416864"
        },
        {
            "Approaches the standard normal distribution as the degrees of freedom grow",
            "SELECT studentTCDF(1.96, 4), studentTCDF(1.96, 1000000)",
            "0.9392226800749082\t0.9750019662073651"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Mathematical;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionStudentTCDF>(documentation);
}

}

#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Common/Exception.h>
#include <Common/thread_local_rng.h>
#include <Common/NaNUtils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>

#include <algorithm>
#include <limits>
#include <random>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsUInt64 max_rand_distribution_trials;
    extern const SettingsFloat max_rand_distribution_parameter;
}

namespace
{

struct DistributionLimits
{
    UInt64 max_trials;
    Float64 max_parameter;
};

/// The distributions of the standard library are sampled with loops that cannot be interrupted. For
/// extreme enough parameters those loops either never terminate or need a number of iterations
/// proportional to the argument, so the query ignores `max_execution_time` and `KILL QUERY` and occupies
/// a thread until the server is restarted. Constant folding executes the function during query analysis,
/// so even a plain `SELECT randChiSquared(1.7976931348623157e308)` hangs before a pipeline exists. The
/// `max_rand_distribution_parameter` and `max_rand_distribution_trials` settings only bound the
/// computation time and may be switched off with 0, therefore the bounds below, which delimit the domain
/// where the samplers are usable at all, apply unconditionally.

/// `std::gamma_distribution`, which backs the chi-squared, Student's t and Fisher's F distributions,
/// draws candidates as `sqrt((3 * shape - 0.75) / w) * (u - 0.5)` where `w = u * (1 - u)` never exceeds
/// 1/4. Once `12 * shape` overflows to infinity, every candidate is infinite, both acceptance criteria
/// evaluate to NaN, and the loop spins forever. All three functions use half of their argument as their
/// shape parameter, so `6 * argument` has to stay finite; the bound keeps a factor of two of headroom
/// for the rounding of the intermediate products, which by itself makes the exact quotient hang.
constexpr Float64 max_degrees_of_freedom = std::numeric_limits<Float64>::max() / 12;

/// `std::binomial_distribution` starts at the mode and walks outwards one value at a time, subtracting the
/// probability of every visited value from a uniform draw, so a single sample costs O(t) in the worst case.
/// It derives the probability of the mode from differences of `lgamma(t + 1)` evaluated in `double`, whose
/// terms grow as `t * ln(t)`; cancelling them therefore loses a relative accuracy of about
/// `t * ln(t) * epsilon`. Every probability the walk accumulates inherits that error, so with roughly that
/// same probability their total stays below 1, the draw lands above the total, and the walk traverses all
/// `t` values instead of the few around the mode it normally needs. Measured for `p = 0.999`, the total
/// falls short of 1 by 3.5e-7 at 10^9 trials, by 1.9e-5 at 10^10, by 2.9e-4 at 10^11 and by 3.2e-3 at
/// 10^12, while the runaway walk itself takes seconds at 10^9 trials and hours at 10^12. Nothing above the
/// default of `max_rand_distribution_trials` is therefore safe, and that default is exactly what this
/// bound keeps: the setting can still lower the limit for `randBinomial`, but no longer raise it.
constexpr UInt64 max_number_of_trials = 1'000'000'000;

/// The settings bound the computation time and are disabled by 0; the hard bounds above always hold.
Float64 effectiveMaxDegreesOfFreedom(const DistributionLimits & limits)
{
    if (limits.max_parameter > 0)
        return std::min(limits.max_parameter, max_degrees_of_freedom);
    return max_degrees_of_freedom;
}

UInt64 effectiveMaxNumberOfTrials(const DistributionLimits & limits)
{
    if (limits.max_trials > 0)
        return std::min(limits.max_trials, max_number_of_trials);
    return max_number_of_trials;
}

/// `std::binomial_distribution` returns 0 for `p = 0` and `t` for `p = 1` without entering the walk, so
/// these two degenerate cases are computed in constant time for any number of trials and only the tunable
/// limit applies to them.
UInt64 effectiveMaxNumberOfTrialsForProbability(const DistributionLimits & limits, Float64 p)
{
    if (p == 0.0 || p == 1.0)
        return limits.max_trials > 0 ? limits.max_trials : std::numeric_limits<UInt64>::max();
    return effectiveMaxNumberOfTrials(limits);
}

struct UniformDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randUniform"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(Float64 min, Float64 max, const DistributionLimits &)
    {
        if (min > max)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument min ({}) of function {} should not be greater than max ({})", min, getName(), max);
    }

    static void generate(Float64 min, Float64 max, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(min, max, limits);
        auto distribution = std::uniform_real_distribution<>(min, max);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 min, Float64 max, const DistributionLimits & limits)
    {
        checkParameters(min, max, limits);
        auto distribution = std::uniform_real_distribution<>(min, max);
        return distribution(thread_local_rng);
    }
};

struct NormalDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randNormal"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(Float64 /*mean*/, Float64 stddev, const DistributionLimits &)
    {
        if (stddev < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument stddev of function {} should be non-negative", getName());
    }

    static void generate(Float64 mean, Float64 stddev, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(mean, stddev, limits);
        auto distribution = std::normal_distribution<>(mean, stddev);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 mean, Float64 stddev, const DistributionLimits & limits)
    {
        checkParameters(mean, stddev, limits);
        auto distribution = std::normal_distribution<>(mean, stddev);
        return distribution(thread_local_rng);
    }
};

struct LogNormalDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randLogNormal"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(Float64 /*mean*/, Float64 stddev, const DistributionLimits &)
    {
        if (stddev < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument stddev of function {} should be non-negative", getName());
    }

    static void generate(Float64 mean, Float64 stddev, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(mean, stddev, limits);
        auto distribution = std::lognormal_distribution<>(mean, stddev);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 mean, Float64 stddev, const DistributionLimits & limits)
    {
        checkParameters(mean, stddev, limits);
        auto distribution = std::lognormal_distribution<>(mean, stddev);
        return distribution(thread_local_rng);
    }
};

struct ExponentialDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randExponential"; }
    static constexpr size_t getNumberOfArguments() { return 1; }

    static void checkParameters(Float64 lambda, const DistributionLimits &)
    {
        if (lambda <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (lambda) of function {} should be greater than zero", getName());
    }

    static void generate(Float64 lambda, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(lambda, limits);
        auto distribution = std::exponential_distribution<>(lambda);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 lambda, const DistributionLimits & limits)
    {
        checkParameters(lambda, limits);
        auto distribution = std::exponential_distribution<>(lambda);
        return distribution(thread_local_rng);
    }
};

struct ChiSquaredDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randChiSquared"; }
    static constexpr size_t getNumberOfArguments() { return 1; }

    static void checkParameters(Float64 degree_of_freedom, const DistributionLimits & limits)
    {
        if (degree_of_freedom <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} should be greater than zero", getName());
        if (degree_of_freedom > effectiveMaxDegreesOfFreedom(limits))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} is too large: {}", getName(), degree_of_freedom);
    }

    static void generate(Float64 degree_of_freedom, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(degree_of_freedom, limits);
        auto distribution = std::chi_squared_distribution<>(degree_of_freedom);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 degree_of_freedom, const DistributionLimits & limits)
    {
        checkParameters(degree_of_freedom, limits);
        auto distribution = std::chi_squared_distribution<>(degree_of_freedom);
        return distribution(thread_local_rng);
    }
};

struct StudentTDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randStudentT"; }
    static constexpr size_t getNumberOfArguments() { return 1; }

    static void checkParameters(Float64 degree_of_freedom, const DistributionLimits & limits)
    {
        if (degree_of_freedom <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} should be greater than zero", getName());
        if (degree_of_freedom > effectiveMaxDegreesOfFreedom(limits))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} is too large: {}", getName(), degree_of_freedom);
    }

    static void generate(Float64 degree_of_freedom, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(degree_of_freedom, limits);
        auto distribution = std::student_t_distribution<>(degree_of_freedom);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 degree_of_freedom, const DistributionLimits & limits)
    {
        checkParameters(degree_of_freedom, limits);
        auto distribution = std::student_t_distribution<>(degree_of_freedom);
        return distribution(thread_local_rng);
    }
};

struct FisherFDistribution
{
    using ReturnType = DataTypeFloat64;
    static constexpr const char * getName() { return "randFisherF"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(Float64 d1, Float64 d2, const DistributionLimits & limits)
    {
        if (d1 <= 0 || d2 <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} should be greater than zero", getName());
        if (const Float64 max_parameter = effectiveMaxDegreesOfFreedom(limits); d1 > max_parameter || d2 > max_parameter)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (degrees of freedom) of function {} is too large: d1={}, d2={}", getName(), d1, d2);
    }

    static void generate(Float64 d1, Float64 d2, ColumnFloat64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(d1, d2, limits);
        auto distribution = std::fisher_f_distribution<>(d1, d2);
        for (auto & elem : container)
            elem = distribution(thread_local_rng);
    }

    static Float64 generateValue(Float64 d1, Float64 d2, const DistributionLimits & limits)
    {
        checkParameters(d1, d2, limits);
        auto distribution = std::fisher_f_distribution<>(d1, d2);
        return distribution(thread_local_rng);
    }
};

struct BernoulliDistribution
{
    using ReturnType = DataTypeUInt8;
    static constexpr const char * getName() { return "randBernoulli"; }
    static constexpr size_t getNumberOfArguments() { return 1; }

    static void checkParameters(Float64 p, const DistributionLimits &)
    {
        if (p < 0.0 || p > 1.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of function {} should be inside [0, 1] because it is a probability", getName());
    }

    static void generate(Float64 p, ColumnUInt8::Container & container, const DistributionLimits & limits)
    {
        checkParameters(p, limits);
        auto distribution = std::bernoulli_distribution(p);
        for (auto & elem : container)
            elem = static_cast<UInt8>(distribution(thread_local_rng));
    }

    static UInt8 generateValue(Float64 p, const DistributionLimits & limits)
    {
        checkParameters(p, limits);
        auto distribution = std::bernoulli_distribution(p);
        return static_cast<UInt8>(distribution(thread_local_rng));
    }
};

struct BinomialDistribution
{
    using ReturnType = DataTypeUInt64;
    static constexpr const char * getName() { return "randBinomial"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(UInt64 t, Float64 p, const DistributionLimits & limits)
    {
        if (p < 0.0 || p > 1.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of function {} should be inside [0, 1] because it is a probability", getName());
        if (t > effectiveMaxNumberOfTrialsForProbability(limits, p))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (number of experiments) of function {} is too large: {}", getName(), t);
    }

    static void generate(UInt64 t, Float64 p, ColumnUInt64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(t, p, limits);
        auto distribution = std::binomial_distribution<UInt64>(t, p);
        for (auto & elem : container)
            elem = static_cast<UInt64>(distribution(thread_local_rng));
    }

    static UInt64 generateValue(UInt64 t, Float64 p, const DistributionLimits & limits)
    {
        checkParameters(t, p, limits);
        auto distribution = std::binomial_distribution<UInt64>(t, p);
        return static_cast<UInt64>(distribution(thread_local_rng));
    }
};

struct NegativeBinomialDistribution
{
    using ReturnType = DataTypeUInt64;
    static constexpr const char * getName() { return "randNegativeBinomial"; }
    static constexpr size_t getNumberOfArguments() { return 2; }

    static void checkParameters(UInt64 t, Float64 p, const DistributionLimits & limits)
    {
        if (p < 0.0 || p > 1.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of function {} should be inside [0, 1] because it is a probability", getName());
        if (limits.max_trials > 0 && t > limits.max_trials)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (number of experiments) of function {} is too large: {}", getName(), t);
    }

    static void generate(UInt64 t, Float64 p, ColumnUInt64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(t, p, limits);
        auto distribution = std::negative_binomial_distribution<UInt64>(t, p);
        for (auto & elem : container)
            elem = static_cast<UInt64>(distribution(thread_local_rng));
    }

    static UInt64 generateValue(UInt64 t, Float64 p, const DistributionLimits & limits)
    {
        checkParameters(t, p, limits);
        auto distribution = std::negative_binomial_distribution<UInt64>(t, p);
        return static_cast<UInt64>(distribution(thread_local_rng));
    }
};

struct PoissonDistribution
{
    using ReturnType = DataTypeUInt64;
    static constexpr const char * getName() { return "randPoisson"; }
    static constexpr size_t getNumberOfArguments() { return 1; }

    static void checkParameters(UInt64 n, const DistributionLimits & limits)
    {
        if (limits.max_trials > 0 && n > limits.max_trials)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument (mean) of function {} is too large: {}", getName(), n);
    }

    static void generate(UInt64 n, ColumnUInt64::Container & container, const DistributionLimits & limits)
    {
        checkParameters(n, limits);
        auto distribution = std::poisson_distribution<UInt64>(static_cast<double>(n));
        for (auto & elem : container)
            elem = static_cast<UInt64>(distribution(thread_local_rng));
    }

    static UInt64 generateValue(UInt64 n, const DistributionLimits & limits)
    {
        checkParameters(n, limits);
        auto distribution = std::poisson_distribution<UInt64>(static_cast<double>(n));
        return static_cast<UInt64>(distribution(thread_local_rng));
    }
};

}

/** Function which will generate values according to the specified distribution
  * Parameters of the distribution may be given as constants (then the whole column is generated at once)
  * or as arbitrary non-constant expressions (then a value is generated for each row from the parameters of this row).
  * Similar to the functions rand and rand64 an additional 'tag' argument could be added to the
  * end of arguments list (this argument will be ignored) which suppresses common subexpression elimination.
  * Example: SELECT randNormal(0, 1, 1), randNormal(0, 1, 2) FROM numbers(10)
  * This query will return two different columns
  */
template <typename Distribution>
class FunctionRandomDistribution final : public IFunction
{
private:
    DistributionLimits limits;

    template <typename ResultType>
    [[nodiscard]] ResultType getParameterFromConstColumn(size_t parameter_number, const ColumnsWithTypeAndName & arguments) const
    {
        if (parameter_number >= arguments.size())
            throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Parameter number ({}) is greater than the size of arguments ({}). This is a bug",
                            parameter_number, arguments.size());

        const IColumn * col = arguments[parameter_number].column.get();

        if (!isColumnConst(*col))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Parameter number {} of function {} must be constant.", parameter_number, getName());

        const Field field = assert_cast<const ColumnConst &>(*col).getField();

        /// FieldVisitorConvertToNumber wraps a negative Int64 around when converting it to an unsigned type.
        if constexpr (std::is_unsigned_v<ResultType>)
        {
            if (field.getType() == Field::Types::Int64 && field.safeGet<Int64>() < 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Parameter number {} of function {} cannot be negative, got {}",
                    parameter_number, getName(), field.safeGet<Int64>());
        }

        auto parameter = applyVisitor(FieldVisitorConvertToNumber<ResultType>(), field);

        if (isNaN(parameter) || !std::isfinite(parameter))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter number {} of function {} cannot be NaN or infinite", parameter_number, getName());

        return parameter;
    }

    /// The same as getParameterFromConstColumn but for non-constant columns: reads the parameter from the specified row.
    template <typename ResultType>
    ResultType getParameterFromColumn(size_t parameter_number, const ColumnsWithTypeAndName & arguments, size_t row_num) const
    {
        if (parameter_number >= arguments.size())
            throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Parameter number ({}) is greater than the size of arguments ({}). This is a bug",
                            parameter_number, arguments.size());

        const IColumn & col = *arguments[parameter_number].column;

        auto parameter = applyVisitor(FieldVisitorConvertToNumber<ResultType>(), col[row_num]);

        if (isNaN(parameter) || !std::isfinite(parameter))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter number {} of function {} cannot be NaN or infinite", parameter_number, getName());

        return parameter;
    }

    bool allParametersAreConstant(const ColumnsWithTypeAndName & arguments) const
    {
        for (size_t i = 0; i < Distribution::getNumberOfArguments(); ++i)
        {
            if (!isColumnConst(*arguments[i].column))
                return false;
        }
        return true;
    }

public:
    explicit FunctionRandomDistribution(DistributionLimits limits_) : limits(limits_) {}

    static FunctionPtr create(ContextPtr context)
    {
        DistributionLimits limits_
        {
            .max_trials = context->getSettingsRef()[Setting::max_rand_distribution_trials],
            .max_parameter = static_cast<double>(context->getSettingsRef()[Setting::max_rand_distribution_parameter]),
        };
        return std::make_shared<FunctionRandomDistribution<Distribution>>(limits_);
    }

    static constexpr auto name = Distribution::getName();
    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return Distribution::getNumberOfArguments(); }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        const String return_type = typename Distribution::ReturnType{}.getName();
        String args;
        for (size_t i = 0; i < Distribution::getNumberOfArguments(); ++i)
        {
            if (i) args += ", ";
            args += "Float | NativeInteger";
        }
        return "(" + args + ", [Any]) -> " + return_type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        /// If all parameters are constant, the whole column is generated at once from the parameters read only once.
        /// Otherwise the parameters are read, validated and applied for each row separately.
        const bool parameters_are_constant = allParametersAreConstant(arguments);

        if constexpr (std::is_same_v<Distribution, BernoulliDistribution>)
        {
            auto res_column = ColumnUInt8::create(input_rows_count);
            auto & res_data = res_column->getData();
            if (parameters_are_constant)
            {
                Distribution::generate(getParameterFromConstColumn<Float64>(0, arguments), res_data, limits);
            }
            else
            {
                for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                    res_data[row_num] = Distribution::generateValue(getParameterFromColumn<Float64>(0, arguments, row_num), limits);
            }
            return res_column;
        }
        else if constexpr (std::is_same_v<Distribution, BinomialDistribution> || std::is_same_v<Distribution, NegativeBinomialDistribution>)
        {
            auto res_column = ColumnUInt64::create(input_rows_count);
            auto & res_data = res_column->getData();
            if (parameters_are_constant)
            {
                Distribution::generate(getParameterFromConstColumn<UInt64>(0, arguments), getParameterFromConstColumn<Float64>(1, arguments), res_data, limits);
            }
            else
            {
                for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                    res_data[row_num] = Distribution::generateValue(getParameterFromColumn<UInt64>(0, arguments, row_num), getParameterFromColumn<Float64>(1, arguments, row_num), limits);
            }
            return res_column;
        }
        else if constexpr (std::is_same_v<Distribution, PoissonDistribution>)
        {
            auto res_column = ColumnUInt64::create(input_rows_count);
            auto & res_data = res_column->getData();
            if (parameters_are_constant)
            {
                Distribution::generate(getParameterFromConstColumn<UInt64>(0, arguments), res_data, limits);
            }
            else
            {
                for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                    res_data[row_num] = Distribution::generateValue(getParameterFromColumn<UInt64>(0, arguments, row_num), limits);
            }
            return res_column;
        }
        else
        {
            auto res_column = ColumnFloat64::create(input_rows_count);
            auto & res_data = res_column->getData();
            if constexpr (Distribution::getNumberOfArguments() == 1)
            {
                if (parameters_are_constant)
                {
                    Distribution::generate(getParameterFromConstColumn<Float64>(0, arguments), res_data, limits);
                }
                else
                {
                    for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                        res_data[row_num] = Distribution::generateValue(getParameterFromColumn<Float64>(0, arguments, row_num), limits);
                }
            }
            else if constexpr (Distribution::getNumberOfArguments() == 2)
            {
                if (parameters_are_constant)
                {
                    Distribution::generate(getParameterFromConstColumn<Float64>(0, arguments), getParameterFromConstColumn<Float64>(1, arguments), res_data, limits);
                }
                else
                {
                    for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                        res_data[row_num] = Distribution::generateValue(getParameterFromColumn<Float64>(0, arguments, row_num), getParameterFromColumn<Float64>(1, arguments, row_num), limits);
                }
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "More than two arguments specified for function {}", getName());
            }

            return res_column;
        }
    }
};


REGISTER_FUNCTION(Distribution)
{
    FunctionDocumentation::Description description = R"(
Returns a random Float64 number drawn uniformly from the interval $[\min, \max]$.
    )";
    FunctionDocumentation::Syntax syntax = "randUniform(min, max[, x])";
    FunctionDocumentation::Arguments arguments = {
        {"min", "Left boundary of the range (inclusive).", {"Float64"}},
        {"max", "Right boundary of the range (inclusive).", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a random number drawn uniformly from the interval formed by `min` and `max`.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT randUniform(5.5, 10) FROM numbers(5)", R"(
┌─randUniform(5.5, 10)─┐
│    8.094978491443102 │
│   7.3181248914450885 │
│    7.177741903868262 │
│    6.483347380953762 │
│    6.122286382885112 │
└──────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 10};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionRandomDistribution<UniformDistribution>>(documentation);

    FunctionDocumentation::Description description_normal = R"(
Returns a random Float64 number drawn from a [normal distribution](https://en.wikipedia.org/wiki/Normal_distribution).
    )";
    FunctionDocumentation::Syntax syntax_normal = "randNormal(mean, stddev[, x])";
    FunctionDocumentation::Arguments arguments_normal = {
        {"mean", "The mean value of distribution", {"Float64"}},
        {"stddev", "The standard deviation of the distribution", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_normal = {"Returns a random Float64 number drawn from the specified normal distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_normal = {
        {"Usage example", "SELECT randNormal(10, 2) FROM numbers(5)", R"(
┌──randNormal(10, 2)─┐
│ 13.389228911709653 │
│  8.622949707401295 │
│ 10.801887062682981 │
│ 4.5220192605895315 │
│ 10.901239123982567 │
└────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_normal = {22, 10};
    FunctionDocumentation::Category category_normal = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_normal = {description_normal, syntax_normal, arguments_normal, {}, returned_value_normal, examples_normal, introduced_in_normal, category_normal};

    factory.registerFunction<FunctionRandomDistribution<NormalDistribution>>(documentation_normal);


    FunctionDocumentation::Description description_lognormal = R"(
Returns a random Float64 number drawn from a [log-normal distribution](https://en.wikipedia.org/wiki/Log-normal_distribution).
    )";
    FunctionDocumentation::Syntax syntax_lognormal = "randLogNormal(mean, stddev[, x])";
    FunctionDocumentation::Arguments arguments_lognormal = {
        {"mean", "The mean value of distribution.", {"Float64"}},
        {"stddev", "The standard deviation of the distribution.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_lognormal = {"Returns a random Float64 number drawn from the specified log-normal distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_lognormal = {
        {"Usage example", "SELECT randLogNormal(100, 5) FROM numbers(5)", R"(
┌─randLogNormal(100, 5)─┐
│  1.295699673937363e48 │
│  9.719869109186684e39 │
│  6.110868203189557e42 │
│  9.912675872925529e39 │
│ 2.3564708490552458e42 │
└───────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_lognormal = {22, 10};
    FunctionDocumentation::Category category_lognormal = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_lognormal = {description_lognormal, syntax_lognormal, arguments_lognormal, {}, returned_value_lognormal, examples_lognormal, introduced_in_lognormal, category_lognormal};

    factory.registerFunction<FunctionRandomDistribution<LogNormalDistribution>>(documentation_lognormal);


    FunctionDocumentation::Description description_exponential = R"(
Returns a random Float64 number drawn from an [exponential distribution](https://en.wikipedia.org/wiki/Exponential_distribution).
    )";
    FunctionDocumentation::Syntax syntax_exponential = "randExponential(lambda[, x])";
    FunctionDocumentation::Arguments arguments_exponential = {
        {"lambda", "Rate parameter or lambda value of the distribution", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_exponential = {"Returns a random Float64 number drawn from the specified exponential distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_exponential = {
        {"Usage example", "SELECT randExponential(1/10) FROM numbers(5)", R"(
┌─randExponential(divide(1, 10))─┐
│              44.71628934340778 │
│              4.211013337903262 │
│             10.809402553207766 │
│              15.63959406553284 │
│             1.8148392319860158 │
└────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_exponential = {22, 10};
    FunctionDocumentation::Category category_exponential = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_exponential = {description_exponential, syntax_exponential, arguments_exponential, {}, returned_value_exponential, examples_exponential, introduced_in_exponential, category_exponential};

    factory.registerFunction<FunctionRandomDistribution<ExponentialDistribution>>(documentation_exponential);


    FunctionDocumentation::Description description_chisquared = R"(
Returns a random Float64 number drawn from a [chi-square distribution](https://en.wikipedia.org/wiki/Chi-squared_distribution).
    )";
    FunctionDocumentation::Syntax syntax_chisquared = "randChiSquared(degree_of_freedom[, x])";
    FunctionDocumentation::Arguments arguments_chisquared = {
        {"degree_of_freedom", "Degrees of freedom.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_chisquared = {"Returns a random Float64 number drawn from the specified chi-square distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_chisquared = {
        {"Usage example", "SELECT randChiSquared(10) FROM numbers(5)", R"(
┌─randChiSquared(10)─┐
│ 10.015463656521543 │
│  9.621799919882768 │
│   2.71785015634699 │
│ 11.128188665931908 │
│  4.902063104425469 │
└────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_chisquared = {22, 10};
    FunctionDocumentation::Category category_chisquared = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_chisquared = {description_chisquared, syntax_chisquared, arguments_chisquared, {}, returned_value_chisquared, examples_chisquared, introduced_in_chisquared, category_chisquared};

    factory.registerFunction<FunctionRandomDistribution<ChiSquaredDistribution>>(documentation_chisquared);

    FunctionDocumentation::Description description_studentt = R"(
Returns a random Float64 number drawn from a [Student's t-distribution](https://en.wikipedia.org/wiki/Student%27s_t-distribution).
    )";
    FunctionDocumentation::Syntax syntax_studentt = "randStudentT(degree_of_freedom[, x])";
    FunctionDocumentation::Arguments arguments_studentt = {
        {"degree_of_freedom", "Degrees of freedom.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_studentt = {"Returns a random Float64 number drawn from the specified Student's t-distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_studentt = {
        {"Usage example", "SELECT randStudentT(10) FROM numbers(5)", R"(
┌─────randStudentT(10)─┐
│   1.2217309938538725 │
│   1.7941971681200541 │
│ -0.28192176076784664 │
│   0.2508897721303792 │
│  -2.7858432909761186 │
└──────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_studentt = {22, 10};
    FunctionDocumentation::Category category_studentt = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_studentt = {description_studentt, syntax_studentt, arguments_studentt, {}, returned_value_studentt, examples_studentt, introduced_in_studentt, category_studentt};

    factory.registerFunction<FunctionRandomDistribution<StudentTDistribution>>(documentation_studentt);


    FunctionDocumentation::Description description_fisherf = R"(
Returns a random Float64 number drawn from an [F-distribution](https://en.wikipedia.org/wiki/F-distribution).
    )";
    FunctionDocumentation::Syntax syntax_fisherf = "randFisherF(d1, d2[, x])";
    FunctionDocumentation::Arguments arguments_fisherf = {
        {"d1", "d1 degree of freedom in `X = (S1 / d1) / (S2 / d2)`.", {"Float64"}},
        {"d2", "d2 degree of freedom in `X = (S1 / d1) / (S2 / d2)`.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_fisherf = {"Returns a random Float64 number drawn from the specified F-distribution", {"Float64"}};
    FunctionDocumentation::Examples examples_fisherf = {
        {"Usage example", "SELECT randFisherF(10, 3) FROM numbers(5)", R"(
┌─randFisherF(10, 20)─┐
│  0.7204609609506184 │
│  0.9926258472572916 │
│  1.4010752726735863 │
│ 0.34928401507025556 │
│  1.8216216009473598 │
└─────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_fisherf = {22, 10};
    FunctionDocumentation::Category category_fisherf = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_fisherf = {description_fisherf, syntax_fisherf, arguments_fisherf, {}, returned_value_fisherf, examples_fisherf, introduced_in_fisherf, category_fisherf};

    factory.registerFunction<FunctionRandomDistribution<FisherFDistribution>>(documentation_fisherf);


    FunctionDocumentation::Description description_bernoulli = R"(
Returns a random Float64 number drawn from a [Bernoulli distribution](https://en.wikipedia.org/wiki/Bernoulli_distribution).
    )";
    FunctionDocumentation::Syntax syntax_bernoulli = "randBernoulli(probability[, x])";
    FunctionDocumentation::Arguments arguments_bernoulli = {
        {"probability", "The probability of success as a value between `0` and `1`.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_bernoulli = {"Returns a random Float64 number drawn from the specified Bernoulli distribution.", {"UInt64"}};
    FunctionDocumentation::Examples examples_bernoulli = {
        {"Usage example", "SELECT randBernoulli(.75) FROM numbers(5)", R"(
┌─randBernoulli(0.75)─┐
│                   1 │
│                   1 │
│                   0 │
│                   1 │
│                   1 │
└─────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_bernoulli = {22, 10};
    FunctionDocumentation::Category category_bernoulli = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_bernoulli = {description_bernoulli, syntax_bernoulli, arguments_bernoulli, {}, returned_value_bernoulli, examples_bernoulli, introduced_in_bernoulli, category_bernoulli};

    factory.registerFunction<FunctionRandomDistribution<BernoulliDistribution>>(documentation_bernoulli);


    FunctionDocumentation::Description description_binomial = R"(
Returns a random Float64 number drawn from a [binomial distribution](https://en.wikipedia.org/wiki/Binomial_distribution).
    )";
    FunctionDocumentation::Syntax syntax_binomial = "randBinomial(experiments, probability[, x])";
    FunctionDocumentation::Arguments arguments_binomial = {
        {"experiments", "The number of experiments", {"UInt64"}},
        {"probability", "The probability of success in each experiment as a value between `0` and `1`", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_binomial = {"Returns a random Float64 number drawn from the specified binomial distribution.", {"UInt64"}};
    FunctionDocumentation::Examples examples_binomial = {
        {"Usage example", "SELECT randBinomial(100, .75) FROM numbers(5)", R"(
┌─randBinomial(100, 0.75)─┐
│                      74 │
│                      78 │
│                      76 │
│                      77 │
│                      80 │
└─────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_binomial = {22, 10};
    FunctionDocumentation::Category category_binomial = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_binomial = {description_binomial, syntax_binomial, arguments_binomial, {}, returned_value_binomial, examples_binomial, introduced_in_binomial, category_binomial};

    factory.registerFunction<FunctionRandomDistribution<BinomialDistribution>>(documentation_binomial);


    FunctionDocumentation::Description description_negativebinomial = R"(
Returns a random Float64 number drawn from a [negative binomial distribution](https://en.wikipedia.org/wiki/Negative_binomial_distribution).
    )";
    FunctionDocumentation::Syntax syntax_negativebinomial = "randNegativeBinomial(experiments, probability[, x])";
    FunctionDocumentation::Arguments arguments_negativebinomial = {
        {"experiments", "The number of experiments.", {"UInt64"}},
        {"probability", "`The probability of failure in each experiment as a value between `0` and `1`.", {"Float64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_negativebinomial = {"Returns a random Float64 number drawn from the specified negative binomial distribution", {"UInt64"}};
    FunctionDocumentation::Examples examples_negativebinomial = {
        {"Usage example", "SELECT randNegativeBinomial(100, .75) FROM numbers(5)", R"(
┌─randNegativeBinomial(100, 0.75)─┐
│                              33 │
│                              32 │
│                              39 │
│                              40 │
│                              50 │
└─────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_negativebinomial = {22, 10};
    FunctionDocumentation::Category category_negativebinomial = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_negativebinomial = {description_negativebinomial, syntax_negativebinomial, arguments_negativebinomial, {}, returned_value_negativebinomial, examples_negativebinomial, introduced_in_negativebinomial, category_negativebinomial};

    factory.registerFunction<FunctionRandomDistribution<NegativeBinomialDistribution>>(documentation_negativebinomial);


    FunctionDocumentation::Description description_poisson = R"(
Returns a random Float64 number drawn from a [Poisson distribution](https://en.wikipedia.org/wiki/Poisson_distribution) distribution.
    )";
    FunctionDocumentation::Syntax syntax_poisson = "randPoisson(n[, x])";
    FunctionDocumentation::Arguments arguments_poisson = {
        {"n", "The mean number of occurrences.", {"UInt64"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_poisson = {"Returns a random Float64 number drawn from the specified Poisson distribution.", {"UInt64"}};
    FunctionDocumentation::Examples examples_poisson = {
        {"Usage example", "SELECT randPoisson(10) FROM numbers(5)", R"(
┌─randPoisson(10)─┐
│               8 │
│               8 │
│               7 │
│              10 │
│               6 │
└─────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_poisson = {22, 10};
    FunctionDocumentation::Category category_poisson = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation_poisson = {description_poisson, syntax_poisson, arguments_poisson, {}, returned_value_poisson, examples_poisson, introduced_in_poisson, category_poisson};

    factory.registerFunction<FunctionRandomDistribution<PoissonDistribution>>(documentation_poisson);
}

}

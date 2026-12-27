#include <Functions/FunctionFactory.h>
#include <Functions/FunctionMathBinaryFloat64.h>
#include <cmath>

namespace DB
{
namespace
{
    /// PromQL uses Go's `math.Mod`. SQL `modulo` computes `x - trunc(x / y) * y` for floats,
    /// where rounding or overflow in the intermediate steps can change the remainder.
    struct PromQLModuloName
    {
        static constexpr auto name = "__promqlModulo";
    };

    using FunctionPromQLModulo = FunctionMathBinaryFloat64<BinaryFunctionVectorized<PromQLModuloName, std::fmod>>;
}

REGISTER_FUNCTION(PromQLModulo)
{
    factory.registerFunction<FunctionPromQLModulo>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
}
}

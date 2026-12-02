#include <Functions/FunctionFactory.h>

/// Include this last — see the reason inside
#include <Functions/FunctionsNumericIndexedVector.h>

namespace DB
{

REGISTER_FUNCTION(NumericIndexedVectorBuild)
{
    /// numericIndexedVectorBuild
    {
        FunctionDocumentation::Description description = R"(
Creates a NumericIndexedVector from a map. The map's keys represent the vector's index and map's value represents the vector's value.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorBuild(map)";
        FunctionDocumentation::Arguments arguments = {
            {"map", "A mapping from index to value.", {"Map"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a NumericIndexedVector object.", {"AggregateFunction"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
-- A NumericIndexedVector is a binary value, so it is shown with `hex`.
SELECT
    hex(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS res,
    toTypeName(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS type;
            )",
            R"(
┌─res────────────────────────────────────────────────────────────────┬─type───────────────────────────────────────────────────────┐
│ 080000000000000001010000020103000002020300000201030000020203010101 │ AggregateFunction(groupNumericIndexedVector, UInt8, UInt8) │
└────────────────────────────────────────────────────────────────────┴────────────────────────────────────────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorBuild>(documentation);
    }
}

}

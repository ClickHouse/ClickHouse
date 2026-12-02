#include <Functions/FunctionFactory.h>

/// Include this last — see the reason inside
#include <Functions/FunctionsNumericIndexedVector.h>

namespace DB
{

REGISTER_FUNCTION(NumericIndexedVectorToNumber)
{
    /// numericIndexedVectorGetValue
    {
        FunctionDocumentation::Description description = R"(
Retrieves the value corresponding to a specified index from a numericIndexedVector.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorGetValue(v, i)";
        FunctionDocumentation::Arguments arguments = {
            {"v", "", {"numericIndexedVector"}},
            {"i", "The index for which the value is to be retrieved.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"A numeric value with the same type as the value type of NumericIndexedVector.", {"(U)Int*", "Float*"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT numericIndexedVectorGetValue(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30])), 3) AS res;
            )",
            R"(
┌─res─┐
│  30 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorGetValueImpl>(documentation);
    }

    /// numericIndexedVectorCardinality
    {
        FunctionDocumentation::Description description = R"(
Returns the cardinality (number of unique indexes) of the numericIndexedVector.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorCardinality(v)";
        FunctionDocumentation::Arguments arguments = {
            {"v", "", {"numericIndexedVector"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the number of unique indexes.", {"UInt64"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT numericIndexedVectorCardinality(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS res;
            )",
            R"(
┌─res─┐
│   3 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorCardinality>(documentation);
    }

    /// numericIndexedVectorAllValueSum
    {
        FunctionDocumentation::Description description = R"(
Returns the sum of all values in the numericIndexedVector.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorAllValueSum(v)";
        FunctionDocumentation::Arguments arguments = {
            {"v", "", {"numericIndexedVector"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the sum.", {"Float64"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT numericIndexedVectorAllValueSum(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS res;
            )",
            R"(
┌─res─┐
│  60 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorAllValueSum>(documentation);
    }
}

}

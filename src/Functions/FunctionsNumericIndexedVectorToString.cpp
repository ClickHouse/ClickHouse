#include <Functions/FunctionFactory.h>

/// Include this last — see the reason inside
#include <Functions/FunctionsNumericIndexedVector.h>

namespace DB
{

REGISTER_FUNCTION(NumericIndexedVectorToString)
{
    /// numericIndexedVectorShortDebugString
    {
        FunctionDocumentation::Description description = R"(
Returns internal information of the numericIndexedVector in JSON format.
This function is primarily used for debugging purposes.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorShortDebugString(v)";
        FunctionDocumentation::Arguments arguments = {
            {"v", "", {"numericIndexedVector"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a JSON string containing debug information.", {"String"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT numericIndexedVectorShortDebugString(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS res FORMAT Vertical;
            )",
            R"(
Row 1:
──────
res: {"vector_type":"BSI","index_type":"char8_t","value_type":"char8_t","integer_bit_num":8,"fraction_bit_num":0,"zero_indexes_info":{"cardinality":0},"non_zero_indexes_info":{"total_cardinality":3,"all_value_sum":60,"number_of_bitmaps":8,"bitmap_info":{"cardinality":{"0":0,"1":2,"2":2,"3":2,"4":2,"5":0,"6":0,"7":0}}}}
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorShortDebugString>(documentation);
    }

    /// numericIndexedVectorToMap
    {
        FunctionDocumentation::Description description = R"(
Converts a numericIndexedVector to a map.
        )";
        FunctionDocumentation::Syntax syntax = "numericIndexedVectorToMap(v)";
        FunctionDocumentation::Arguments arguments = {
            {"v", "", {"numericIndexedVector"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a map with index-value pairs.", {"Map"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT numericIndexedVectorToMap(numericIndexedVectorBuild(mapFromArrays([1, 2, 3], [10, 20, 30]))) AS res;
            )",
            R"(
┌─res──────────────┐
│ {1:10,2:20,3:30} │
└──────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::NumericIndexedVector;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionNumericIndexedVectorToMap>(documentation);
    }
}

}

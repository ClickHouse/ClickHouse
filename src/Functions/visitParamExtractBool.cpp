#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsVisitParam.h>
#include <Functions/FunctionsStringSearch.h>


namespace DB
{

struct ExtractBool
{
    using ResultType = UInt8;

    static UInt8 extract(const UInt8 * begin, const UInt8 * end)
    {
        return begin + 4 <= end && 0 == strncmp(reinterpret_cast<const char *>(begin), "true", 4);
    }
};

struct NameSimpleJSONExtractBool { static constexpr auto name = "simpleJSONExtractBool"; };
struct NameSimpleJSONExtractBoolFromValue { static constexpr auto name = "__simpleJSONExtractBoolFromValue"; };
using FunctionSimpleJSONExtractBoolFromValue = FunctionSimpleJSONExtractFromValue<SimpleJSONBoolFromValue, NameSimpleJSONExtractBoolFromValue>;
using FunctionSimpleJSONExtractBool = SimpleJSONOverloadResolver<
    FunctionsStringSearch<ExtractParamImpl<NameSimpleJSONExtractBool, ExtractBool>>,
    FunctionSimpleJSONOfObject<NameSimpleJSONExtractBool, FunctionSimpleJSONExtractBoolFromValue>>;

REGISTER_FUNCTION(VisitParamExtractBool)
{
    FunctionDocumentation::Description description = R"(
Parses a true/false value from the value of the field named `field_name`.
The result is `UInt8`.

Since version 26.12, `json` can also be a [`JSON`](/reference/data-types/newjson) value.
Then the function reads only `json['field_name']`, the path `field_name` from the root.
It returns `1` if the value is the `Bool` value `true`.
)";
    FunctionDocumentation::Syntax syntax = "simpleJSONExtractBool(json, field_name)";
    FunctionDocumentation::Arguments arguments = {
        {"json", "The JSON in which the field is searched for.", {"String", "JSON"}},
        {"field_name", "The name of the field to search for.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
    R"(
Returns `1` if the value of the field is `true`, `0` otherwise. This means this function will return `0` including (and not only) in the following cases:
- If the field doesn't exists.
- If the field contains `true` as a string, e.g.: `{"field":"true"}`.
- If the field contains `1` as a numerical value.)",
    {"UInt8"}
    };
    FunctionDocumentation::Examples example = {
    {
        "Usage example",
        R"(
CREATE TABLE jsons
(
    `json` String
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO jsons VALUES ('{"foo":false,"bar":true}');
INSERT INTO jsons VALUES ('{"foo":"true","qux":1}');

SELECT simpleJSONExtractBool(json, 'bar') FROM jsons ORDER BY json;
SELECT simpleJSONExtractBool(json, 'foo') FROM jsons ORDER BY json;
        )",
        R"(
0
1
0
0
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

    factory.registerFunction<FunctionSimpleJSONExtractBool>(documentation);
    factory.registerFunction<FunctionSimpleJSONExtractBoolFromValue>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
    factory.registerAlias("visitParamExtractBool", "simpleJSONExtractBool");
}

}

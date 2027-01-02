#include <Functions/FunctionsStringSearch.h>
#include <Functions/FunctionFactory.h>
#include <Functions/CountSubstringsImpl.h>


namespace DB
{
namespace
{

struct NameCountSubstrings
{
    static constexpr auto name = "countSubstrings";
};

struct NameKQLCountOf
{
    static constexpr auto name = "__kqlCountOf";
};

using FunctionKQLCountOf = FunctionsStringSearch<CountSubstringsImpl<NameKQLCountOf, PositionCaseSensitiveASCII, true>>;
using FunctionCountSubstrings = FunctionsStringSearch<CountSubstringsImpl<NameCountSubstrings, PositionCaseSensitiveASCII>>;

}

REGISTER_FUNCTION(CountSubstrings)
{
    FunctionDocumentation::Description description = "Returns how often a substring `needle` occurs in a string `haystack`.";
    FunctionDocumentation::Syntax syntax = "countSubstrings(haystack, needle[, start_pos])";
    FunctionDocumentation::Arguments arguments =
    {
        {"haystack", "String in which the search is performed. [String](/reference/data-types/string) or [Enum](/reference/data-types/enum)."},
        {"needle", "Substring to be searched. [String](/reference/data-types/string)."},
        {"start_pos", "Position (1-based) in `haystack` at which the search starts. [UInt](/reference/data-types/int-uint). Optional."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The number of occurrences.", {"UInt64"}};
    FunctionDocumentation::Examples examples =
    {
    {
        "Usage example",
        "SELECT countSubstrings('aaaa', 'aa');",
        R"(
┌─countSubstrings('aaaa', 'aa')─┐
│                             2 │
└───────────────────────────────┘
        )"
    },
    {
        "With start_pos argument",
        "SELECT countSubstrings('abc___abc', 'abc', 4);",
        R"(
┌─countSubstrings('abc___abc', 'abc', 4)─┐
│                                      1 │
└────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringSearch;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionCountSubstrings>(documentation, FunctionFactory::Case::Insensitive);

    factory.registerFunction<FunctionKQLCountOf>(FunctionDocumentation{
        .description = "Counts overlapping literal matches for KQL countof().",
        .examples = {{"Overlapping matches", "SELECT __kqlCountOf('aaaa', 'aa')", "3"}},
        .introduced_in = {27, 1},
        .category = FunctionDocumentation::Category::Internal
    });
}
}

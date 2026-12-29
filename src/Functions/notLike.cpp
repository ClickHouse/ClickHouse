#include <Functions/FunctionsStringSearch.h>
#include <Functions/FunctionFactory.h>
#include <Functions/MatchImpl.h>

namespace DB
{
namespace
{

struct NameNotLike
{
    static constexpr auto name = "notLike";
};

using NotLikeImpl = MatchImpl<NameNotLike, MatchTraits::Syntax::Like, MatchTraits::Case::Sensitive, MatchTraits::Result::Negate>;
using FunctionNotLike = FunctionsStringSearch<NotLikeImpl>;

}

REGISTER_FUNCTION(NotLike)
{
    FunctionDocumentation::Description description = "Similar to [`like`](#like) but negates the result. Supports the optional `ESCAPE` clause (see `like`).";
    FunctionDocumentation::Syntax syntax = R"(
notLike(haystack, pattern[, escape_character])
-- haystack NOT LIKE pattern [ESCAPE 'escape_character']
    )";
    FunctionDocumentation::Arguments arguments = {
        {"haystack", "Value to match against the pattern. Converted to `String` as in [`like`](#like).", {"Any"}},
        {"pattern", "LIKE pattern to match against.", {"String"}},
        {"escape_character", "Optional single-character string to use as the escape character instead of `\\`. Default: `\\`.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if the string does not match the `LIKE` pattern, otherwise `0`.", {"UInt8"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        "SELECT notLike('ClickHouse', '%House%');",
        R"(
┌─notLike('ClickHouse', '%House%')─┐
│                                0 │
└──────────────────────────────────┘
        )"
    },
    {
        "Non-matching pattern",
        "SELECT notLike('ClickHouse', '%SQL%');",
        R"(
┌─notLike('ClickHouse', '%SQL%')─┐
│                              1 │
└────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringSearch;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionNotLike>(documentation);
}

}

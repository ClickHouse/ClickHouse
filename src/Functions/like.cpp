#include <Functions/like.h>
#include <Functions/FunctionFactory.h>


namespace DB
{

REGISTER_FUNCTION(Like)
{
    FunctionDocumentation::Description description = R"(
Returns whether `haystack` matches the `LIKE` expression `pattern`.

By default, `LIKE`, `NOT LIKE`, `ILIKE`, and `NOT ILIKE` cast non-string values to `String` before matching.
Set `allow_implicit_string_conversion_in_like = 0` to accept only `String`, `FixedString`, and `Enum` values.

Since version 27.1, `LIKE` and `ILIKE` also search inside composite values. They return `1` if any element matches:

- `Array`: the elements.
- `Tuple`: the elements, but not their names.
- `Map`: the keys and the values.
- `JSON`: the values at all paths, but not the path names.

Nested composite values are searched in the same way. A `NULL` element does not match any pattern.
`NOT LIKE` and `NOT ILIKE` return `1` if no element matches.

A `LIKE` expression can contain normal characters and the following metasymbols:

- `%` indicates an arbitrary number of arbitrary characters (including zero characters).
- `_` indicates a single arbitrary character.
- `\` is for escaping literals `%`, `_` and `\`.

Matching is based on UTF-8, e.g. `_` matches the Unicode code point `¥` which is represented in UTF-8 using two bytes.

If the haystack or the `LIKE` expression are not valid UTF-8, the behavior is undefined.

No automatic Unicode normalization is performed, you can use the `normalizeUTF8*` functions for that.

To match against literal `%`, `_` and `\` (which are `LIKE` metacharacters), prepend them with a backslash: `\%`, `\_` and `\\`.
The backslash loses its special meaning (i.e. is interpreted literally) if it prepends a character different than `%`, `_` or `\`.

<Note>
ClickHouse requires backslashes in strings [to be quoted as well](/reference/syntax#string), so you would actually need to write `\\%`, `\\_` and `\\\\`.
</Note>

For `LIKE` expressions of the form `%needle%`, the function is as fast as the `position` function.
All other LIKE expressions are internally converted to a regular expression and executed with a performance similar to function `match`.

The optional `ESCAPE` clause specifies a custom escape character (must be a single ASCII character).
When provided, the custom escape character replaces the default backslash for escaping `%` and `_` metacharacters.
The escape character can escape three things: `%` (literal percent), `_` (literal underscore), and itself (literal escape character).
When a custom escape character is used, the backslash has no special meaning and is treated as a literal character.
   )";
    FunctionDocumentation::Syntax syntax = R"(
like(haystack, pattern[, escape_character])
-- haystack LIKE pattern [ESCAPE 'escape_character']
    )";
    FunctionDocumentation::Arguments arguments = {
        {"haystack", "Value to match against the pattern.", {"Any"}},
        {"pattern", "`LIKE` pattern to match against. Can contain `%` (matches any number of characters), `_` (matches single character), and `\\` for escaping.", {"String"}},
        {"escape_character", "Optional single-character string to use as the escape character instead of `\\`. Default: `\\`.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if the value matches the `LIKE` pattern, otherwise `0`.", {"UInt8"}};
    FunctionDocumentation::Examples examples =
    {
    {
        "Usage example",
        "SELECT like('ClickHouse', '%House');",
        R"(
┌─like('ClickHouse', '%House')─┐
│                            1 │
└──────────────────────────────┘
        )"
    },
    {
        "Single character wildcard",
        "SELECT like('ClickHouse', 'Click_ouse');",
        R"(
┌─like('ClickHouse', 'Click_ouse')─┐
│                                1 │
└──────────────────────────────────┘
        )"
    },
    {
        "Non-matching pattern",
        "SELECT like('ClickHouse', '%SQL%');",
        R"(
┌─like('ClickHouse', '%SQL%')─┐
│                           0 │
└─────────────────────────────┘
        )"
    },
    {
        "Array elements",
        "SELECT [12345, 67890] LIKE '%234%' AS one_element, [12345, 67890] LIKE '%5,6%' AS across_elements;",
        R"(
┌─one_element─┬─across_elements─┐
│           1 │               0 │
└─────────────┴─────────────────┘
        )"
    },
    {
        "ESCAPE clause",
        "SELECT '50%off' LIKE '50#%off' ESCAPE '#';",
        R"(
┌─like('50%off', '50#%off', '#')─┐
│                              1 │
└────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringSearch;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionLike>(documentation);
}

}

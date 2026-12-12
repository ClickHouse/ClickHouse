#pragma once

#include <array>
#include <string_view>

namespace DB
{

/// Name of the internal function that evaluates several of the `JSON*` functions on the same document, parsing it once.
/// A query with `JSONExtractString(json, 'a')` and `JSONExtractInt(json, 'b')` parses `json` twice for every row.
/// `FuseJSONFunctionsPass` replaces such calls with elements of the tuple returned by this function.
///
/// The arguments are the document, followed by the description of every call: the name of the function, the number of
/// its remaining arguments, and these arguments, which are constants. The result is a tuple with an element for every call,
/// of the type that the function itself returns.
///
///     __JSONFused(json, 'JSONExtractString', 1, 'a', 'JSONExtractInt', 2, 'b', 'c')
///
/// returns `(JSONExtractString(json, 'a'), JSONExtractInt(json, 'b', 'c'))`.
inline constexpr std::string_view FUSED_JSON_FUNCTION_NAME = "__JSONFused";

/// The functions that `__JSONFused` can evaluate. `FunctionsJSON.cpp` implements each of them and checks that this list agrees.
/// The list is here and not in `FunctionsJSON.cpp`, because the query tree passes are not linked with the functions.
inline constexpr std::array<std::string_view, 10> FUSABLE_JSON_FUNCTION_NAMES = {
    "JSONHas",
    "JSONLength",
    "JSONType",
    "JSONExtractInt",
    "JSONExtractUInt",
    "JSONExtractFloat",
    "JSONExtractBool",
    "JSONExtractString",
    "JSONExtractRaw",
    "JSONExtract",
};

/// Whether `__JSONFused` can evaluate the function with this name.
inline constexpr bool isFusableJSONFunction(std::string_view function_name)
{
    for (const auto & name : FUSABLE_JSON_FUNCTION_NAMES)
    {
        if (name == function_name)
            return true;
    }
    return false;
}

}

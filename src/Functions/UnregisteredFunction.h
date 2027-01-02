#pragma once

#include <algorithm>
#include <array>
#include <string_view>


namespace DB
{

/// The names of the functions that are valid in a query but are registered in no factory, because the analyzer or
/// the interpreter replaces them before a function is looked up. Code that looks every function of an expression up
/// in a factory has to step around them, and recognizes them through here.
namespace UnregisteredFunctionName
{
inline constexpr std::string_view lambda = "lambda";
inline constexpr std::string_view exists = "exists";
inline constexpr std::string_view untuple = "untuple";
inline constexpr std::string_view grouping = "grouping";

inline constexpr std::array all = {lambda, exists, untuple, grouping};
}

/// Whether this is the name of one of these functions.
constexpr bool isUnregisteredFunctionName(std::string_view function_name)
{
    return std::ranges::contains(UnregisteredFunctionName::all, function_name);
}

}

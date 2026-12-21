#pragma once

#include <cstdint>
#include <initializer_list>
#include <optional>
#include <string_view>


namespace DB
{

/// The functions that are valid in a query but are registered in no factory, because the analyzer or the interpreter
/// replaces them before a function is looked up. Code that looks every function of an expression up in a factory
/// has to step around them, and recognizes them through here.
enum class UnregisteredFunction : uint8_t
{
    Lambda,
    Exists,
    Untuple,
    Grouping,
};

/// The name of the function as it is written in a query.
constexpr std::string_view getUnregisteredFunctionName(UnregisteredFunction function)
{
    switch (function)
    {
        case UnregisteredFunction::Lambda: return "lambda";
        case UnregisteredFunction::Exists: return "exists";
        case UnregisteredFunction::Untuple: return "untuple";
        case UnregisteredFunction::Grouping: return "grouping";
    }
}

/// Which of these functions has this name. Returns `std::nullopt` for the name of any other function.
constexpr std::optional<UnregisteredFunction> tryGetUnregisteredFunction(std::string_view function_name)
{
    for (auto function :
        {UnregisteredFunction::Lambda, UnregisteredFunction::Exists, UnregisteredFunction::Untuple, UnregisteredFunction::Grouping})
    {
        if (function_name == getUnregisteredFunctionName(function))
            return function;
    }
    return std::nullopt;
}

}

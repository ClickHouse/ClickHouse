#pragma once

#include <string_view>

namespace DB
{

/// How a hidden secret is shown, bare and as a SQL string literal.
inline constexpr std::string_view HIDDEN_SECRET = "[HIDDEN]";
inline constexpr std::string_view HIDDEN_SECRET_LITERAL = "'[HIDDEN]'";

}

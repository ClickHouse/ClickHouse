#pragma once

#include <base/types.h>

#include <string_view>


namespace DB
{

/// Converts the string constants and quoted identifiers of a query from a PostgreSQL client into ClickHouse
/// syntax with the same values. The PostgreSQL wire reports `standard_conforming_strings = on`, so clients
/// escape a value by doubling its quotes only: a backslash is an ordinary character in '...' and "...".
/// The ClickHouse lexer reads a backslash as an escape, so every query text from the client must pass
/// through this function before anything else scans it.
///
/// Syntax that PostgreSQL does not have keeps its ClickHouse meaning: `//` comments, and backtick and
/// Unicode-quoted tokens are copied unchanged. `# ` is an operator in PostgreSQL but a comment in ClickHouse,
/// so it is rejected.
///
/// Throws `SYNTAX_ERROR` for an unterminated token and for a construct that has no safe conversion.
String convertPostgreSQLQuoting(std::string_view query);

}

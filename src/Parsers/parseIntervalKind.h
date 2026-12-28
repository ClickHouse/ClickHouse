#pragma once

#include <Parsers/IParser.h>
#include <Common/IntervalKind.h>

#include <string_view>


namespace DB
{
/// Parses an interval kind.
bool parseIntervalKind(IParser::Pos & pos, Expected & expected, IntervalKind & result);

/** Parses a string like `30 days` or `1 day 2 hours` into the AST of the interval it describes, the same way
  * as the string in `INTERVAL '30 days'`: one `toInterval*` function for a single `<number> <interval kind>` pair,
  * or a `tuple` of them for several pairs. Returns nullptr if the string is not such a sequence of pairs.
  */
ASTPtr tryParseIntervalString(std::string_view value);

/// Whether `parseIntervalKind` reads `word` written as a bare word as an interval kind, as `second` or `d`.
bool isIntervalKindKeyword(std::string_view word);
}

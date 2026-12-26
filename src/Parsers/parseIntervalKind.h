#pragma once

#include <Parsers/IParser.h>
#include <Common/IntervalKind.h>

#include <string_view>


namespace DB
{
/// Parses an interval kind.
bool parseIntervalKind(IParser::Pos & pos, Expected & expected, IntervalKind & result);

/// Whether `parseIntervalKind` reads `word` written as a bare word as an interval kind, as `second` or `d`.
bool isIntervalKindKeyword(std::string_view word);
}

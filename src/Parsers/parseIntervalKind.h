#pragma once

#include <Parsers/IParser.h>

namespace DB
{

struct IntervalKind;

}


namespace DB
{
/// Parses an interval kind.
bool parseIntervalKind(IParser::Pos & pos, Expected & expected, IntervalKind & result);
}

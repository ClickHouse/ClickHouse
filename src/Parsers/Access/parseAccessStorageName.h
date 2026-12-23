#pragma once

#include <Parsers/IParser.h>
#include <Parsers/parseIdentifierOrStringLiteral.h>


namespace DB
{

/// Parses the name of an access storage: an identifier or a string literal.
inline bool parseAccessStorageName(IParser::Pos & pos, Expected & expected, String & storage_name)
{
    return parseIdentifierOrStringLiteral(pos, expected, storage_name);
}

}

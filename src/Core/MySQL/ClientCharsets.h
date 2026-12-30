#pragma once

#include <base/types.h>

#include <string_view>


namespace DB::MySQLProtocol
{

/** The character set in which a MySQL client sends the text of its queries. The client declares it in the handshake,
  * as the identifier of a collation, and can change it with `SET NAMES`.
  *
  * The server does not convert the text of queries: the lexer reads the bytes as they are, and takes each byte below
  * 0x80 for an ASCII character. This is correct for single-byte character sets, for `utf8mb3` and `utf8mb4`, and for
  * the multibyte character sets in which a character has no quote and no backslash byte (`ujis`, `eucjpms`, `gb2312`,
  * `euckr`). It is not correct for:
  * - `big5`, `cp932`, `gb18030`, `gbk` and `sjis`: the second byte of a character can be 0x5C, a backslash;
  * - `ucs2`, `utf16`, `utf16le` and `utf32`: a character can contain any byte.
  * A client in such a character set escapes a quote after a character that ends with 0x5C as `\'`. The lexer reads
  * 0x5C 0x5C as an escaped backslash and ends the string literal at the quote, so the rest of the value runs as SQL.
  * The server does not support these character sets.
  */

/// Returns the character set of the collation, or an empty string for an unknown collation.
std::string_view getCharsetOfCollation(UInt8 collation_id);

/// Returns whether a client can send queries in this character set. The name is case-insensitive.
/// Returns false for an unknown character set.
bool isClientCharsetSupported(std::string_view charset);

}

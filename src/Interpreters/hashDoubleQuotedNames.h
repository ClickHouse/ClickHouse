#pragma once

#include <Common/SipHash.h>

namespace DB
{

class IAST;

/// Under `standard` name matching a double quote pins a name to exact matching, so `ORDER BY X` and
/// `ORDER BY "X"` can bind to different expressions. The AST hash does not see quote styles (formatting
/// does not preserve them, and the hash must survive a format/reparse round trip), so caches keyed by
/// an AST (the query result cache, the cache of table function results) mix the positions of the
/// double-quoted names into their keys with this function. Nothing is mixed in for an AST without
/// double quotes; the result tells whether anything was.
bool updateHashWithDoubleQuotedNames(const IAST & ast, SipHash & hash);

}

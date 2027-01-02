#include <Parsers/ASTDatabaseOrNone.h>
#include <Parsers/updateTreeHashField.h>
#include <Common/quoteString.h>
#include <Common/SipHash.h>
#include <IO/Operators.h>

namespace DB
{
void ASTDatabaseOrNone::formatImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const
{
    if (none)
    {
        ostr << "NONE";
        return;
    }
    // Always back-quote the database name to avoid collision with the NONE keyword.
    // Using backQuoteIfNeed would emit an unquoted NONE, which the parser would then
    // read back as the sentinel (no default database) instead of the database name.
    ostr << backQuote(database_name);
}

void ASTDatabaseOrNone::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
    /// Both fields are produced by the formatter (`NONE` / the quoted database name), so they
    /// survive the format -> parse round-trip that the debug-build AST consistency check requires.
    hash_state.update(none);
    updateTreeHashField(hash_state, database_name);
}

}

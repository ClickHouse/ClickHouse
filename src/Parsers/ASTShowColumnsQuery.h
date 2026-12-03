#pragma once

#include <Core/IdentifierName.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTQueryWithOutput.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// Query SHOW COLUMNS
class ASTShowColumnsQuery : public ASTQueryWithOutput
{
public:
    bool extended = false;
    bool full = false;
    bool not_like = false;
    bool case_insensitive_like = false;

    ASTPtr where_expression;
    ASTPtr limit_length;

    String database;
    String table;
    IdentifierPartQuote database_quote = IdentifierPartQuote::Unquoted;
    IdentifierPartQuote table_quote = IdentifierPartQuote::Unquoted;

    String like;

    /// `LIKE ''` is distinct from omitting the filter altogether.
    bool has_like = false;

    String getID(char) const override { return "ShowColumns"; }
    ASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Show; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    /// `where_expression` and `limit_length` are not in `children`, so they are checked here.
    bool hasSecretParts() const override;

protected:
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}

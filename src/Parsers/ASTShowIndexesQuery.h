#pragma once

#include <Core/IdentifierName.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTQueryWithOutput.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// Query SHOW INDEXES
class ASTShowIndexesQuery : public ASTQueryWithOutput
{
public:
    bool extended = false;

    ASTPtr where_expression;

    String database;
    String table;
    IdentifierPartQuote database_quote = IdentifierPartQuote::Unquoted;
    IdentifierPartQuote table_quote = IdentifierPartQuote::Unquoted;

    String getID(char) const override { return "ShowIndexes"; }
    ASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Show; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    /// `where_expression` is a separate pointer to a node that `children` holds too, so a visitor
    /// that replaces a child has to be able to repair it.
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}

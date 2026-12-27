#pragma once
#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// Common AST for TCL queries
class ASTTransactionControl : public IAST
{
public:
    enum QueryType
    {
        BEGIN,
        COMMIT,
        ROLLBACK,
        SET_SNAPSHOT,
    };

    QueryType action;

    UInt64 snapshot{};    /// For SET TRANSACTION SNAPSHOT ...

    ASTTransactionControl() : action(BEGIN), snapshot(0) {}
    explicit ASTTransactionControl(QueryType action_) : action(action_) {}

    String getID(char /*delimiter*/) const override { return "ASTTransactionControl"; }
    MutableASTPtr clone() const override { return make_intrusive<ASTTransactionControl>(*this); }

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    QueryKind getQueryKind() const override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & format, FormatState & /*state*/, FormatStateStacked /*frame*/) const override;
};

}

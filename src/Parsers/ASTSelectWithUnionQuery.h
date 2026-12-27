#pragma once

#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/SelectUnionMode.h>

namespace Poco::JSON { class Object; }

namespace DB
{
/** Single SELECT query or multiple SELECT queries with UNION
 * or UNION or UNION DISTINCT
  */
class ASTSelectWithUnionQuery : public ASTQueryWithOutput
{
public:
    String getID(char) const override { return "SelectWithUnionQuery"; }

    MutableASTPtr clone() const override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    QueryKind getQueryKind() const override { return QueryKind::Select; }

    SelectUnionMode union_mode{};
    SelectUnionModes list_of_modes;
    bool is_normalized = false;

    ASTPtr list_of_selects;

    SelectUnionModesSet set_of_modes;

    /// Consider any mode other than ALL as non-default.
    bool hasNonDefaultUnionMode() const;

    bool hasQueryParameters() const;

    NameToNameMap getQueryParameters() const;

protected:
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &list_of_selects);
        ASTQueryWithOutput::forEachPointerToChild(f);
    }

private:
    /// This variable is optional as we want to set it on the first call to hasQueryParameters
    /// and return the same variable on future calls to hasQueryParameters
    /// its mutable as we set it in const function
    mutable std::optional<bool> has_query_parameters;

};

/// Makes a query `<select_1> UNION ALL <select_2> UNION ALL ...`
/// `selects` must not be empty. Each element of `selects` is either an `ASTSelectQuery` or an `ASTSelectWithUnionQuery`.
/// An `ASTSelectWithUnionQuery` with a single select is replaced with that select,
/// and one with more selects is kept as a nested query.
ASTPtr makeASTUnionAll(ASTs && selects);

}

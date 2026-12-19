#pragma once

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{
/** subquery in with statement
  */
class ASTWithElement : public IAST
{
public:
    String name;
    ASTPtr subquery;
    ASTPtr aliases;

    bool is_materialized = false; /// WITH t AS MATERIALIZED (subquery)

    /// WITH RECURSIVE t USING KEY (a, b) AS (subquery), a keyed recursive CTE:
    /// the recursion accumulates one row per key (new rows replace same-key rows)
    /// and each step's working table contains only the changed rows.
    ASTPtr key_columns;

    /** Get the text that identifies this element. */
    String getID(char) const override { return "WithElement"; }

    MutableASTPtr clone() const override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

protected:
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &subquery);
        f(nullptr, &aliases);
        f(nullptr, &key_columns);
    }
};

}

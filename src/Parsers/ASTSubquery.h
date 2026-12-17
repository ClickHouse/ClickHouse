#pragma once

#include <Parsers/ASTWithAlias.h>

#include <memory>


namespace DB
{

/// Identifies one `AS MATERIALIZED` declaration by pointer identity, without retaining its AST.
struct MaterializedCTEOrigin
{
};
using MaterializedCTEOriginPtr = std::shared_ptr<const MaterializedCTEOrigin>;

/** SELECT subquery
  */
class ASTSubquery : public ASTWithAlias
{
public:
    /// Set on expanded references, not on the declaration. For `WITH a AS (SELECT 1) SELECT * FROM a AS b`, this is `a`.
    String cte_name;

    /// Shared by a materialized CTE declaration in a view and its expanded copies via `clone`.
    /// This is in-memory provenance only, not part of the SQL text or tree hash.
    MaterializedCTEOriginPtr materialized_cte_origin;

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Subquery"; }

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr clone() const override
    {
        auto clone = make_intrusive<ASTSubquery>(*this);
        clone->cloneChildren();
        return clone;
    }

    ASTSubquery() = default;

    explicit ASTSubquery(ASTPtr child)
    {
        children.emplace_back(std::move(child));
    }

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    String getAliasOrColumnName() const override;
    String tryGetAlias() const override;

protected:
    void formatImplWithoutAlias(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
    void appendColumnNameImpl(WriteBuffer & ostr) const override;
};

}

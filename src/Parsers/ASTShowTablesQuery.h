#pragma once

#include <iomanip>
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOutput.h>

namespace Poco::JSON { class Object; }

namespace DB
{


/** Query SHOW TABLES or SHOW DATABASES or SHOW CLUSTERS or SHOW CACHES or SHOW MERGES
  */
class ASTShowTablesQuery : public ASTQueryWithOutput
{
public:
    bool databases = false;
    bool clusters = false;
    bool cluster = false;
    bool dictionaries = false;
    /// `SHOW [MATERIALIZED] VIEWS`: `materialized` lists only the materialized views.
    bool views = false;
    bool materialized = false;
    bool m_settings = false;
    bool merges = false;
    bool changed = false;
    bool temporary = false;
    bool caches = false;
    bool full = false;

    IAST * from{};

    String cluster_str;
    String like;

    /// `LIKE ''` is distinct from omitting the filter altogether.
    bool has_like = false;

    bool not_like = false;
    bool case_insensitive_like = false;

    ASTPtr where_expression;
    ASTPtr limit_length;

    String getID(char) const override { return "ShowTables"; }
    ASTPtr clone() const override;
    QueryKind getQueryKind() const override { return QueryKind::Show; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    String getFrom() const;

protected:
    /// `from`, `where_expression` and `limit_length` are separate pointers to nodes that `children`
    /// holds too, so a visitor that replaces a child has to be able to repair them.
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatLike(WriteBuffer & ostr, const FormatSettings & settings) const;
    void formatLimit(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const;
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}

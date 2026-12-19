#pragma once

#include <Parsers/IAST.h>
#include <Storages/DataDestinationType.h>
#include <Storages/TTLMode.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/** Element of TTL expression.
  */
class ASTTTLElement : public IAST
{
public:
    TTLMode mode;
    DataDestinationType destination_type;
    /// The disk, the volume or the table.
    String destination_name;
    /// The database of the table of `TO TABLE`: empty until the definition is qualified.
    String destination_database;
    bool if_exists = false;

    /// The keys and the assignments of `GROUP BY ... SET ...` and the codec of `RECOMPRESS`.
    /// These are separate pointers to nodes that `children` holds too: change them with `setGroupBy`
    /// and `setRecompressionCodec`.
    ASTs group_by_key;
    ASTs group_by_assignments;

    ASTPtr recompression_codec;

    ASTTTLElement()
        : mode(TTLMode::DELETE)
        , destination_type(DataDestinationType::DELETE)
        , if_exists(false)
        , ttl_expr_pos(-1)
        , where_expr_pos(-1)
    {
    }

    ASTTTLElement(TTLMode mode_, DataDestinationType destination_type_, const String & destination_name_, bool if_exists_)
        : mode(mode_)
        , destination_type(destination_type_)
        , destination_name(destination_name_)
        , if_exists(if_exists_)
        , ttl_expr_pos(-1)
        , where_expr_pos(-1)
    {
    }

    String getID(char) const override { return "TTLElement"; }

    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr ttl() const { return getExpression(ttl_expr_pos); }
    ASTPtr where() const { return getExpression(where_expr_pos); }

    void setTTL(ASTPtr && ast) { setExpression(ttl_expr_pos, std::forward<ASTPtr>(ast)); }
    void setWhere(ASTPtr && ast) { setExpression(where_expr_pos, std::forward<ASTPtr>(ast)); }

    /// Replace the keys and the assignments of `GROUP BY ... SET ...`, keeping `children` in sync.
    void setGroupBy(ASTs keys, ASTs assignments);
    /// Replace the codec of `RECOMPRESS` (or remove it, with `nullptr`), keeping `children` in sync.
    void setRecompressionCodec(ASTPtr codec);

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    /// A visitor that replaces a child has to be able to repair the members that point to it.
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;

private:
    int ttl_expr_pos;
    int where_expr_pos;

    void setExpression(int & pos, ASTPtr && ast);
    ASTPtr getExpression(int pos, bool clone = false) const;
    /// Remove a child and correct the positions of the expressions that follow it.
    void removeChild(const ASTPtr & child);
};

}

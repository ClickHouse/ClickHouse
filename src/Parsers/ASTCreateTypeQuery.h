#pragma once

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTCreateTypeQuery : public IAST
{
public:
    String name;
    String base_type;
    bool or_replace = false;
    bool local = false;

    const ASTs & checks() const { return children; }

    String getID(char delim) const override { return "CreateTypeQuery" + (delim + name); }
    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
    QueryKind getQueryKind() const override { return QueryKind::Create; }
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

}

#pragma once

#include <Parsers/IAST.h>

namespace DB
{

class ASTDatabaseOrNone : public IAST
{
public:
    bool none = false;
    String database_name;

    bool isNone() const { return none; }
    String getID(char) const override { return "DatabaseOrNone"; }
    MutableASTPtr clone() const override { return make_intrusive<ASTDatabaseOrNone>(*this); }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};
}



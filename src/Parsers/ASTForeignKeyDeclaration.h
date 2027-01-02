#pragma once

#include <Parsers/IAST.h>

namespace DB
{

/*
 * Currently ignore the foreign key node, flesh it out when needed
 */
class ASTForeignKeyDeclaration : public IAST
{
public:
    String name;

    String getID(char) const override { return "Foreign Key"; }

    MutableASTPtr clone() const override
    {
        auto res = make_intrusive<ASTForeignKeyDeclaration>();
        res->name = name;
        return res;
    }
};

}

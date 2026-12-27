#pragma once

#include <Functions/JSONPath/ASTs/ASTJSONPathQuery.h>
#include <Parsers/IAST.h>

namespace DB
{
class ASTJSONPath : public IAST
{
public:
    String getID(char) const override { return "ASTJSONPath"; }

    MutableASTPtr clone() const override { return make_intrusive<ASTJSONPath>(*this); }

    const ASTJSONPathQuery * jsonpath_query{};

protected:
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(reinterpret_cast<const IAST **>(&jsonpath_query), nullptr);
    }
};

}

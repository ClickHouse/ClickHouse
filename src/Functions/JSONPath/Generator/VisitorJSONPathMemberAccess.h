#pragma once

#include <Functions/JSONPath/ASTs/ASTJSONPathMemberAccess.h>
#include <Functions/JSONPath/Generator/IVisitor.h>
#include <Functions/JSONPath/Generator/VisitorStatus.h>

namespace DB
{
template <typename JSONParser>
class VisitorJSONPathMemberAccess : public IVisitor<JSONParser>
{
public:
    explicit VisitorJSONPathMemberAccess(ASTPtr member_access_ast_)
        : member_access_ast(std::move(member_access_ast_))
        , member_access_ptr(member_access_ast->as<ASTJSONPathMemberAccess>()) { }

    [[nodiscard]] const char * getName() const { return "VisitorJSONPathMemberAccess"; }

    VisitorStatus apply(typename JSONParser::Element & element) const
    {
        typename JSONParser::Element result;
        element.getObject().find(std::string_view(member_access_ptr->member_name), result);
        element = result;
        return VisitorStatus::Ok;
    }

    VisitorStatus visit(typename JSONParser::Element & element)
    {
        this->setExhausted(true);
        if (!element.isObject())
        {
            return VisitorStatus::Error;
        }
        typename JSONParser::Element result;
        if (!element.getObject().find(std::string_view(member_access_ptr->member_name), result))
        {
            return VisitorStatus::Error;
        }
        apply(element);
        return VisitorStatus::Ok;
    }

    void reinitialize() { this->setExhausted(false); }

    void updateState() { }

private:
    ASTPtr member_access_ast;
    ASTJSONPathMemberAccess * member_access_ptr;
};

}

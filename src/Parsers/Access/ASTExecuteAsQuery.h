#pragma once

#include <Parsers/ASTQueryWithOutput.h>


namespace DB
{

/** EXECUTE AS <user>
  *   or
  * EXECUTE AS <user> <subquery>
  */
class ASTExecuteAsQuery : public ASTQueryWithOutput
{
public:
    /// Owning: these are also kept in `children`, and must own them (a non-owning pointer would
    /// dangle if a child slot is replaced, e.g. by the AST fuzzer).
    ASTPtr target_user;
    ASTPtr subquery;

    String getID(char) const override;
    MutableASTPtr clone() const override;

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        ASTQueryWithOutput::forEachPointerToChild(f);
        f(nullptr, &target_user);
        f(nullptr, &subquery);
    }
};

}

#pragma once

#include <Parsers/IAST.h>


namespace DB
{

class ASTPublicSSHKey : public IAST
{
public:
    String key_base64;
    String type;

    ASTPublicSSHKey() = default;
    ASTPublicSSHKey(String key_base64_, String type_)
        : key_base64(std::move(key_base64_))
        , type(std::move(type_))
    {}
    String getID(char) const override { return "PublicSSHKey"; }
    MutableASTPtr clone() const override { return make_intrusive<ASTPublicSSHKey>(*this); }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const override;
};

}

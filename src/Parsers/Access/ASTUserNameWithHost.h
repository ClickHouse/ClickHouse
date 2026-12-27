#pragma once

#include <Core/Types.h>
#include <Parsers/IAST.h>

namespace DB
{

/** Represents a user name.
  * It can be a simple string or identifier or something like `name@host`.
  * In the last case `host` specifies the hosts user is allowed to connect from.
  * The `host` can be an ip address, ip subnet, or a host name.
  * The % and _ wildcard characters are permitted in `host`.
  * These have the same meaning as for pattern-matching operations performed with the LIKE operator.
  */
class ASTUserNameWithHost : public IAST
{
public:
    ASTUserNameWithHost() = default;
    explicit ASTUserNameWithHost(const String & name_);
    explicit ASTUserNameWithHost(ASTPtr && name_ast_, String && host_pattern_ = "");

    String getHostPattern() const;
    String toString() const;
    String getBaseName() const;
    bool usernameWasQueryParameter() const { return username_was_query_parameter; }

    String getID(char) const override { return "UserNameWithHost"; }
    MutableASTPtr clone() const override;
    void replace(const String & name_);

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &username);
        f(nullptr, &host_pattern);
    }

private:
    String getStringFromAST(const ASTPtr & ast) const;

    ASTPtr username;
    ASTPtr host_pattern;
    bool username_was_query_parameter = false;
};


class ASTUserNamesWithHost : public IAST
{
public:
    ASTUserNamesWithHost() = default;
    explicit ASTUserNamesWithHost(const String & name_);

    size_t size() const { return children.size(); }
    auto begin() const { return children.begin(); }
    auto end() const { return children.end(); }

    bool hasQueryParameters() const
    {
        for (const auto & name : children)
            if (name->as<const ASTUserNameWithHost &>().usernameWasQueryParameter())
                return true;
        return false;
    }

    Strings toStrings() const;
    bool getHostPatternIfCommon(String & out_common_host_pattern) const;

    String getID(char) const override { return "UserNamesWithHost"; }
    MutableASTPtr clone() const override
    {
        auto clone = make_intrusive<ASTUserNamesWithHost>(*this);
        clone->cloneChildren();
        return clone;
    }

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};
}

#include <Parsers/ASTFunctionWithKeyValueArguments.h>

#include <Poco/String.h>
#include <Common/SipHash.h>
#include <Common/maskURIPassword.h>
#include <IO/Operators.h>

namespace DB
{

namespace
{
    /// Keys of a dictionary source whose value must not be shown. Besides the password, this covers
    /// the custom HTTP headers of the `HTTP` source, whose values often carry API tokens. The headers
    /// are hidden as a whole, names included: the query is logged before the dictionary source
    /// validates its structure, so a malformed definition must not leak either.
    /// The `url` and `endpoint` of the `HTTP` source are hidden whole: the userinfo, the path or the query can carry credentials.
    bool isSecretKey(const String & key)
    {
        return key == "password" || key == "headers" || key == "header"
            || key == "url" || key == "endpoint";
    }
}

String ASTPair::getID(char) const
{
    return "pair";
}


ASTPtr ASTPair::clone() const
{
    auto res = make_intrusive<ASTPair>(*this);
    res->children.clear();
    res->set(res->second, second->clone());
    return res;
}


void ASTPair::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << Poco::toUpper(first) << " ";

    if (second_with_brackets)
        ostr << "(";

    if (!settings.show_secrets && isSecretKey(first))
    {
        /// Hide the password and the HTTP headers in the definition of a dictionary:
        /// SOURCE(CLICKHOUSE(host 'example01-01-1' port 9000 user 'default' password '[HIDDEN]' db 'default' table 'ids'))
        ostr << "'[HIDDEN]'";
    }
    else if (!settings.show_secrets && (first == "uri"))
    {
        // Hide password from URI in the defention of a dictionary
        WriteBufferFromOwnString temp_buf;
        FormatSettings tmp_settings(settings.one_line);
        FormatState tmp_state;
        second->format(temp_buf, tmp_settings, tmp_state, frame);

        maskURICredentials(temp_buf.str());
        ostr << temp_buf.str();
    }
    else
    {
        second->format(ostr, settings, state, frame);
    }

    if (second_with_brackets)
        ostr << ")";
}


bool ASTPair::hasSecretParts() const
{
    if (isSecretKey(first))
        return true;
    /// The `uri` is a secret part only when it carries a password, see `formatImpl`.
    if (first == "uri")
    {
        String uri = second->formatWithSecretsOneLine();
        if (maskURICredentials(uri))
            return true;
    }
    return second->hasSecretParts();
}


void ASTPair::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(first.size());
    hash_state.update(first);
    hash_state.update(second_with_brackets);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}


String ASTFunctionWithKeyValueArguments::getID(char delim) const
{
    return "FunctionWithKeyValueArguments " + (delim + name);
}


ASTPtr ASTFunctionWithKeyValueArguments::clone() const
{
    auto res = make_intrusive<ASTFunctionWithKeyValueArguments>(*this);
    res->children.clear();

    if (elements)
    {
        res->elements = elements->clone();
        res->children.push_back(res->elements);
    }

    return res;
}


void ASTFunctionWithKeyValueArguments::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << Poco::toUpper(name) << (has_brackets ? "(" : "");
    elements->format(ostr, settings, state, frame);
    ostr << (has_brackets ? ")" : "");
}


void ASTFunctionWithKeyValueArguments::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(name.size());
    hash_state.update(name);
    hash_state.update(has_brackets);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

}

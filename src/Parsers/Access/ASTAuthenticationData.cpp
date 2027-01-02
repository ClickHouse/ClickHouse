#include <Parsers/Access/ASTAuthenticationData.h>
#include <Parsers/HiddenSecretsCollector.h>

#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Parsers/ASTLiteral.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void formatAuthenticationValidUntil(const IAST & valid_until, bool is_interval, WriteBuffer & ostr, const IAST::FormatSettings & settings)
{
    ostr << (is_interval ? " VALID FOR " : " VALID UNTIL ");
    valid_until.format(ostr, settings);
}

void formatAuthenticationGrants(const AccessRightsElements & grants, WriteBuffer & ostr)
{
    ostr << " GRANTS (";
    if (grants.empty())
        /// The clause is present (checked by the caller with structurallyEmpty()) but grants nothing,
        /// e.g. `GRANTS (USAGE ON *.*)`. `formatElementsWithoutOptions` skips zero-flag elements, which
        /// would produce an empty and unparseable `GRANTS ()`, so emit the canonical no-privileges form.
        ostr << "USAGE ON *.*";
    else
        /// Render precisely: auth-method grants must never be widened by the backward-compatibility
        /// rewrites, otherwise a narrow token grant such as `ALTER USER ON alice` would round-trip as
        /// `ALTER USER ON *.*` through `SHOW CREATE USER`, backup, restart, or `ATTACH USER` and become
        /// broader. Older replicas cannot parse this clause anyway, so there is no compatibility to keep.
        grants.formatElementsWithoutOptions(ostr, /*precise=*/true);
    ostr << ")";
}

ASTPtr ASTAuthenticationData::clone() const
{
    auto res = make_intrusive<ASTAuthenticationData>(*this);
    res->children.clear();
    res->valid_until = nullptr;

    for (const auto & child : children)
    {
        auto child_clone = child->clone();
        if (valid_until && child.get() == valid_until.get())
            res->valid_until = child_clone;
        res->children.push_back(std::move(child_clone));
    }

    return res;
}

void ASTAuthenticationData::setValidUntil(ASTPtr ast)
{
    if (!ast)
        return;
    setOrReplace(valid_until, std::move(ast));
}

void ASTAuthenticationData::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    f(nullptr, &valid_until);
}

std::optional<String> ASTAuthenticationData::getPassword() const
{
    if (contains_password)
    {
        if (const auto * password = children[0]->as<const ASTLiteral>())
        {
            return password->value.safeGet<String>();
        }
    }

    return {};
}

std::optional<String> ASTAuthenticationData::getSalt() const
{
    if (type && (*type == AuthenticationType::SHA256_PASSWORD || *type == AuthenticationType::SCRAM_SHA256_PASSWORD) && numPayloadChildren() == 2)
    {
        if (const auto * salt = children[1]->as<const ASTLiteral>())
        {
            return salt->value.safeGet<String>();
        }
    }

    return {};
}

void ASTAuthenticationData::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);

    /// The base hash covers `children` (password / hash / salt / server name / realm / scheme /
    /// certificate subjects / keys). Everything below is kept outside `children`, yet drives the
    /// formatted text: without it `IDENTIFIED WITH no_password` and `IDENTIFIED WITH ldap SERVER`
    /// minus its children — or `sha256_password` vs `sha256_hash` — could collide.
    hash_state.update(type.has_value());
    if (type)
        hash_state.update(static_cast<UInt8>(*type));

    hash_state.update(contains_password);
    hash_state.update(contains_hash);
    hash_state.update(jwt_use_authenticator);

    hash_state.update(ssl_cert_subject_type.has_value());
    if (ssl_cert_subject_type)
        hash_state.update(*ssl_cert_subject_type);

    /// `valid_until` is registered in `children` (see `setValidUntil`), so the base hash already
    /// covers the deadline expression; fold the flag that distinguishes `VALID UNTIL <timestamp>`
    /// from `VALID FOR <interval>` - the expression child alone cannot.
    hash_state.update(valid_until_is_interval);

    /// `grants` is an `AccessRightsElements`, not an AST, so the base hash cannot see it, yet
    /// `formatImpl` emits it as a `GRANTS (...)` clause. Without folding it,
    /// `IDENTIFIED WITH no_password` and `IDENTIFIED WITH no_password GRANTS (SELECT ON db.t)`
    /// - or two different limits - share a tree hash, and the rewrite-rule matcher fires a rule
    /// written for one of them on the other. Fold a presence bit first: an element list that
    /// grants nothing is still formatted, as the canonical `GRANTS (USAGE ON *.*)`, so the text
    /// alone cannot tell the clause from its absence. Then fold exactly the text the formatter
    /// writes, which keeps the hash stable across the debug-build format -> parse -> format
    /// consistency check.
    const bool has_grants = !grants.structurallyEmpty();
    hash_state.update(has_grants);
    if (has_grants)
    {
        WriteBufferFromOwnString buf;
        formatAuthenticationGrants(grants, buf);
        const auto grants_string = buf.str();
        hash_state.update(grants_string.size());
        hash_state.update(grants_string);
    }
}

void ASTAuthenticationData::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    if (type && *type == AuthenticationType::NO_PASSWORD)
    {
        ostr << " no_password"
                     ;

        if (valid_until)
        {
            formatAuthenticationValidUntil(*valid_until, valid_until_is_interval, ostr, settings);
        }

        if (!grants.structurallyEmpty())
        {
            formatAuthenticationGrants(grants, ostr);
        }

        return;
    }

    String auth_type_name;
    String prefix; /// "BY" or "SERVER" or "REALM"
    bool password = false; /// either a password or hash
    bool salt = false;
    bool parameter = false;
    bool parameters = false;
    bool scheme = false;

    if (type)
    {
        auth_type_name = AuthenticationTypeInfo::get(*type).name;

        switch (*type)
        {
            case AuthenticationType::PLAINTEXT_PASSWORD:
            {
                prefix = "BY";
                password = true;
                break;
            }
            case AuthenticationType::SHA256_PASSWORD:
            {
                if (contains_hash)
                    auth_type_name = "sha256_hash";

                prefix = "BY";
                password = true;
                if (numPayloadChildren() == 2)
                    salt = true;
                break;
            }
            case AuthenticationType::SCRAM_SHA256_PASSWORD:
            {
                if (contains_hash)
                    auth_type_name = "scram_sha256_hash";

                prefix = "BY";
                password = true;
                if (numPayloadChildren() == 2)
                    salt = true;
                break;
            }
            case AuthenticationType::DOUBLE_SHA1_PASSWORD:
            {
                if (contains_hash)
                    auth_type_name = "double_sha1_hash";

                prefix = "BY";
                password = true;
                break;
            }
            case AuthenticationType::JWT:
            {
                prefix = jwt_use_authenticator ? "AUTHENTICATOR" : "CLAIMS";
                parameter = true;
                break;
            }
            case AuthenticationType::LDAP:
            {
                prefix = "SERVER";
                parameter = true;
                break;
            }
            case AuthenticationType::KERBEROS:
            {
                if (numPayloadChildren() != 0)
                {
                    prefix = "REALM";
                    parameter = true;
                }
                break;
            }
            case AuthenticationType::SSL_CERTIFICATE:
            {
                prefix = ssl_cert_subject_type.value();
                parameters = true;
                break;
            }
            case AuthenticationType::BCRYPT_PASSWORD:
            {
                if (contains_hash)
                    auth_type_name = "bcrypt_hash";

                prefix = "BY";
                password = true;
                break;
            }
            case AuthenticationType::SSH_KEY:
            {
                prefix = "BY";
                parameters = true;
                break;
            }
            case AuthenticationType::HTTP:
            {
                prefix = "SERVER";
                parameter = true;
                if (numPayloadChildren() == 2)
                    scheme = true;
                break;
            }
            case AuthenticationType::NO_AUTHENTICATION:
                break;
            case AuthenticationType::NO_PASSWORD: [[fallthrough]];
            case AuthenticationType::MAX:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "AST: Unexpected authentication type {}", toString(*type));
        }
    }
    else
    {
        /// Default password type
        prefix = "BY";
        password = true;
    }

    if (password && !settings.show_secrets)
    {
        if (settings.hidden_secrets)
        {
            settings.hidden_secrets->add(*children[0]);
            if (salt)
                settings.hidden_secrets->add(*children[1]);
        }
        prefix = "";
        password = false;
        salt = false;
        if (type)
            auth_type_name = AuthenticationTypeInfo::get(*type).name;
    }

    if (!auth_type_name.empty())
    {
        ostr << " " << auth_type_name;
    }

    if (!prefix.empty())
    {
        ostr << " " << prefix;
    }

    if (password)
    {
        ostr << " ";
        children[0]->format(ostr, settings);
    }

    if (salt)
    {
        ostr << " SALT ";
        children[1]->format(ostr, settings);
    }

    if (parameter)
    {
        ostr << " ";
        children[0]->format(ostr, settings);
    }
    else if (parameters)
    {
        ostr << " ";
        bool need_comma = false;
        for (size_t i = 0; i < numPayloadChildren(); ++i)
        {
            if (std::exchange(need_comma, true))
                ostr << ", ";
            children[i]->format(ostr, settings);
        }
    }

    if (scheme)
    {
        ostr << " SCHEME ";
        children[1]->format(ostr, settings);
    }

    if (valid_until)
    {
        formatAuthenticationValidUntil(*valid_until, valid_until_is_interval, ostr, settings);
    }

    if (!grants.structurallyEmpty())
    {
        formatAuthenticationGrants(grants, ostr);
    }
}

bool ASTAuthenticationData::hasSecretParts() const
{
    /// Default password type is used hence secret part
    if (!type)
        return true;

    auto auth_type = *type;
    if ((auth_type == AuthenticationType::PLAINTEXT_PASSWORD)
        || (auth_type == AuthenticationType::SHA256_PASSWORD)
        || (auth_type == AuthenticationType::SCRAM_SHA256_PASSWORD)
        || (auth_type == AuthenticationType::DOUBLE_SHA1_PASSWORD)
        || (auth_type == AuthenticationType::BCRYPT_PASSWORD))
        return true;

    return childrenHaveSecretParts();
}

}

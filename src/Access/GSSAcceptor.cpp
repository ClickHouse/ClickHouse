#include <Access/GSSAcceptor.h>
#include <Common/Exception.h>

#if USE_SSL
#   include <Common/Kerberos/ASN1.h>
#   include <Common/Kerberos/Config.h>
#   include <Common/Kerberos/GSSReplayCache.h>
#   include <Common/Kerberos/GSSSPNEGOAdapter.h>
#   include <Common/Kerberos/Keytab.h>
#   include <Common/Kerberos/SPNEGO.h>
#   include <Common/StringUtils.h>

#   include <filesystem>
#   include <optional>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FEATURE_IS_NOT_ENABLED_AT_BUILD_TIME;
    extern const int KERBEROS_ERROR;
}

GSSAcceptorContext::GSSAcceptorContext(const GSSAcceptorContext::Params & params_)
    : params(params_)
{
}

GSSAcceptorContext::~GSSAcceptorContext() = default;

const String & GSSAcceptorContext::getRealm() const
{
    if (!isReady())
        throwNotReady();
    return realm;
}

bool GSSAcceptorContext::isFailed() const
{
    return is_failed;
}

#if USE_SSL

namespace
{

/// The acceptor name of the `principal` setting. Three forms are accepted:
/// - a Kerberos principal `HTTP/host.example.com@EXAMPLE.COM`, also without the realm (then any realm matches);
/// - a GSS-API host based service name `HTTP@host.example.com`, which is the principal `HTTP/host.example.com` of any realm;
/// - a service name `HTTP`, which accepts `HTTP/<any host>` of any realm, as MIT does for a host based name without a host.
/// A name with `/` is a Kerberos principal, else a name with `@` is a host based service name.
struct AcceptorName
{
    std::optional<Kerberos::PrincipalName> principal;
    String service;
};

AcceptorName parseAcceptorName(const String & text)
{
    AcceptorName result;
    if (text.empty())
        return result;

    if (text.find('/') != String::npos)
    {
        /// `HTTP/host@` would be a principal of the empty realm, which would match every realm like a name without `@`.
        if (text.ends_with('@'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Kerberos principal '{}': the realm after `@` is empty", text);
        result.principal = Kerberos::PrincipalName::parse(text);
        return result;
    }

    const size_t at = text.find('@');
    if (at == String::npos)
    {
        result.service = text;
        return result;
    }

    const String service = text.substr(0, at);
    String host = text.substr(at + 1);
    toLowerASCII(host);
    if (service.empty() || host.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Kerberos principal '{}': expected `service@host` or `service/host@REALM`", text);

    Kerberos::PrincipalName principal;
    principal.type = Kerberos::NameType::SRV_HST;
    principal.components.push_back(service);
    principal.components.push_back(std::move(host));
    result.principal = std::move(principal);
    return result;
}

}

void GSSAcceptorContext::reset()
{
    is_ready = false;
    is_failed = false;
    user_name.clear();
    realm.clear();
    acceptor.reset();
    required_service.clear();

    auto config = Kerberos::Config::load();

    String keytab_name;
    if (!params.keytab.empty())
    {
        if (!std::filesystem::exists(params.keytab))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Keytab file not found");
        keytab_name = params.keytab;
    }
    else
    {
        keytab_name = Kerberos::resolveDefaultKeytabName(*config);
    }

    if (!params.principal.empty() && !params.realm.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Realm and principal name cannot be specified simultaneously");

    AcceptorName acceptor_name = parseAcceptorName(params.principal);

    const Int64 clock_skew = config->getClockSkew();
    /// Refused rather than clamped: the replay cache keeps an authenticator only for `MAX_CLOCK_SKEW` seconds.
    if (clock_skew < 0 || clock_skew > Kerberos::GSSReplayCache::MAX_CLOCK_SKEW)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Invalid `clockskew` {} in the Kerberos configuration: HTTP `Negotiate` authentication allows at most {} seconds",
            clock_skew,
            Kerberos::GSSReplayCache::MAX_CLOCK_SKEW);

    auto keytab = std::make_shared<const Kerberos::Keytab>(Kerberos::Keytab::loadFromFile(keytab_name));
    acceptor = std::make_unique<Kerberos::NegotiateAcceptor>(
        std::move(keytab),
        std::move(acceptor_name.principal),
        static_cast<UInt32>(clock_skew),
        Kerberos::GSSReplayCache::getProcessWide(),
        config->getPermittedEncryptionTypes());
    required_service = std::move(acceptor_name.service);
}

String GSSAcceptorContext::processToken(const String & input_token, LoggerPtr log)
{
    String output_token;

    try
    {
        if (is_ready || is_failed || !acceptor)
        {
            /// The configuration and the keytab are read for every new authentication: a malformed token of an
            /// unauthenticated client is refused before that work.
            Kerberos::checkInitialNegotiateToken(input_token);
            reset();
        }

        String reply = acceptor->processToken(input_token);

        if (acceptor->isEstablished())
        {
            const std::string_view mechanism = acceptor->getMechanism();
            if (mechanism != Kerberos::ASN1::ObjectIdentifier::KERBEROS_5 && mechanism != Kerberos::ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT)
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                                "Kerberos authentication succeeded, but: the authentication mechanism is not what was expected");

            const Kerberos::PrincipalName & server = acceptor->getServerPrincipal();
            if (!required_service.empty() && (server.components.size() != 2 || server.components.front() != required_service))
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                                "Kerberos authentication succeeded, but: the ticket is for {}, the acceptor accepts only the service {}",
                                server.toString(), required_service);

            const Kerberos::PrincipalName & client = acceptor->getClientPrincipal();
            /// The anonymous principal of RFC 8062.
            if (client.components.size() == 2 && client.components[0] == "WELLKNOWN" && client.components[1] == "ANONYMOUS")
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos authentication succeeded, but: the initiator does not wish to be authenticated");

            if (client.components.empty() || client.components.front().empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos authentication succeeded, but: the initiator name cannot be extracted");

            if (client.realm.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos authentication succeeded, but: the initiator realm cannot be extracted");

            if (!params.realm.empty() && params.realm != client.realm)
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                                "Kerberos authentication succeeded, but: "
                                "the initiator realm is not what was expected (expected: {}, actual: {})",
                                params.realm, client.realm);

            /// The user name is the first component of the client principal, as before.
            user_name = client.components.front();
            realm = client.realm;
            output_token = std::move(reply);

            is_ready = true;
            is_failed = false;
            acceptor.reset();
        }
        else
        {
            output_token = std::move(reply);
            is_ready = false;
            is_failed = false;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Could not process GSS token");

        is_ready = true;
        is_failed = true;
        user_name.clear();
        realm.clear();
        output_token.clear();
        acceptor.reset();
    }

    return output_token;
}

#else // USE_SSL

void GSSAcceptorContext::reset()
{
}

String GSSAcceptorContext::processToken(const String &, LoggerPtr)
{
    throw Exception(ErrorCodes::FEATURE_IS_NOT_ENABLED_AT_BUILD_TIME, "ClickHouse was built without GSS-API/Kerberos support");
}

#endif // USE_SSL

}

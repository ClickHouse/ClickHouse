#include <Storages/ObjectStorage/HDFS/Client/KerberosSASL.h>
#include <Storages/ObjectStorage/HDFS/Client/RPC.h>

#include <Common/Exception.h>

#if USE_SSL
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Types.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int INCORRECT_DATA;
    extern const int KERBEROS_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace HDFS
{

#if USE_SSL

namespace
{

/// The security layers of RFC 4752, section 3.3: the bits of the first byte of the offer and of the selection.
constexpr UInt8 SECURITY_LAYER_NONE = 1;

/// A principal of the configuration. Without a realm it is in the default realm, as `krb5_parse_name` does.
Kerberos::PrincipalName parseClientPrincipal(const Kerberos::Config & config, const String & text)
{
    Kerberos::PrincipalName principal = Kerberos::PrincipalName::parse(text);
    if (principal.realm.empty())
        principal.realm = config.getDefaultRealm();
    return principal;
}

/// The configured principal of a namenode or datanode, in a concrete realm as MIT `krb5_parse_name` gives it: without
/// `@` the default realm, which must be configured, and an empty realm after `@` is an error. An empty realm would make
/// the KDC client follow referrals, so that any realm could answer for the server.
Kerberos::PrincipalName parseServerPrincipal(const Kerberos::Config & config, const String & text)
{
    /// Parsed with two different default realms: they differ only if the text has no `@`.
    Kerberos::PrincipalName principal = Kerberos::PrincipalName::parse(text, "A");
    if (Kerberos::PrincipalName::parse(text, "B").realm != principal.realm)
        principal.realm = config.getDefaultRealm();
    else if (principal.realm.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The HDFS server principal {} has an empty realm", text);
    return principal;
}

/// `hadoop.security.kerberos.ticket.cache.path`, else `KRB5CCNAME`, else `default_ccache_name` of `krb5.conf`, as MIT.
/// Only the login cache that `createHDFSClient` made may be a keytab login cache.
String resolveCacheName(const Kerberos::Config & config, const String & ticket_cache_path, bool is_login_cache)
{
    return Kerberos::resolveCredentialCacheName(
        ticket_cache_path, config, is_login_cache ? Kerberos::KeytabLoginCache::ALLOW : Kerberos::KeytabLoginCache::REFUSE);
}

}

GSSAPIClient::GSSAPIClient(std::unique_ptr<Kerberos::GSSKerberosInitiator> context_)
    : context(std::move(context_))
{
}

GSSAPIClient::~GSSAPIClient() = default;

bool GSSAPIClient::isServerAuthenticated() const
{
    return context->isComplete();
}

UInt32 getGSSAPIRequestFlags()
{
    using namespace Kerberos;
    return GSSFlag::MUTUAL | GSSFlag::SEQUENCE | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY;
}

String GSSAPIClient::evaluate(std::string_view challenge)
{
    if (complete)
    {
        if (!challenge.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected GSSAPI token from HDFS after the security layer negotiation");
        return {};
    }

    if (!context->isComplete())
    {
        String response = context->step(challenge);
        /// The server is authenticated by the mutual authentication of the context.
        if (context->isComplete() && !(context->getFlags() & Kerberos::GSSFlag::MUTUAL))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos context with HDFS has no mutual authentication");
        return response;
    }

    /// The last step: the server offers the security layers and the maximum size of a message,
    /// and the client selects the layer "none", as only the `auth` quality of protection is supported.
    if (challenge.empty())
        return {};

    const auto offer = context->unwrap(challenge);
    if (offer.message.size() != 4)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid security layer offer of size {} from HDFS", offer.message.size());
    if (!(static_cast<UInt8>(offer.message[0]) & SECURITY_LAYER_NONE))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The HDFS server requires a signed or encrypted connection (hadoop.rpc.protection), which is not supported");

    /// The maximum size of a message that the client receives must be 0 without a security layer.
    const String selection{static_cast<char>(SECURITY_LAYER_NONE), '\0', '\0', '\0'};
    String response = context->wrap(selection, /* confidential= */ false);
    complete = true;
    return response;
}

GSSAPIInitiator createGSSAPIInitiator(
    const String & protocol,
    const String & server_id,
    const Credentials & credentials,
    const String & expected_principal,
    const VectorWithMemoryTracking<String> & refused_tickets)
{
    const auto config = Kerberos::Config::load();

    const Kerberos::PrincipalName target = parseServerPrincipal(*config, expected_principal);

    /// The same as `SaslRpcClient.getServerPrincipal` in Hadoop: the principal that the server advertises must be the configured one.
    if (target.components.size() != 2 || target.components[0] != protocol || target.components[1] != server_id)
        throw Exception(ErrorCodes::ACCESS_DENIED, "HDFS has the Kerberos principal {}/{}, expected {}", protocol, server_id, expected_principal);

    /// The client is the configured principal, else the user of the connection, which is the default principal of the
    /// cache when the client was created: if the cache changes hands later, the connection fails instead of
    /// authenticating as somebody else.
    std::optional<Kerberos::PrincipalName> client;
    if (!credentials.kerberos_principal.empty())
        client = parseClientPrincipal(*config, credentials.kerberos_principal);
    else if (!credentials.user.empty())
        client = parseClientPrincipal(*config, credentials.user);

    const Kerberos::KDCClient kdc_client(config);
    const String cache = resolveCacheName(*config, credentials.kerberos_ticket_cache_path, credentials.kerberos_ticket_cache_is_login);
    GSSAPIInitiator result;
    Kerberos::Credential ticket;
    if (refused_tickets.empty())
    {
        ticket = Kerberos::getServiceTicketUsingCache(kdc_client, cache, target, client ? &*client : nullptr);
    }
    else
    {
        auto retry = Kerberos::getServiceTicketForRetry(kdc_client, cache, target, client ? &*client : nullptr, refused_tickets);
        ticket = std::move(retry.ticket);
        if (retry.new_tickets)
            result.store_after_acceptance = [config, cache, target, new_tickets = std::move(*retry.new_tickets)]
            {
                Kerberos::storeServiceTicket(*config, cache, target, new_tickets);
            };
    }
    result.context = std::make_unique<Kerberos::GSSKerberosInitiator>(std::move(ticket), getGSSAPIRequestFlags(), config->getPermittedEncryptionTypes());
    return result;
}

String getKerberosPrincipalFromCache(const String & principal, const String & ticket_cache_path, bool is_login_cache)
{
    const auto config = Kerberos::Config::load();
    const String cache = resolveCacheName(*config, ticket_cache_path, is_login_cache);

    const auto contents = Kerberos::loadCredentialCache(cache);
    if (!contents)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot get the Kerberos principal for HDFS: no credentials cache found (cache {})", cache);
    if (!principal.empty())
    {
        const Kerberos::PrincipalName expected = parseClientPrincipal(*config, principal);
        if (!(contents->default_principal == expected))
            throw Exception(ErrorCodes::KERBEROS_ERROR,
                "Cannot get the Kerberos principal for HDFS: the cache {} is for {}, expected {}",
                cache, contents->default_principal.toString(), expected.toString());
    }
    return contents->default_principal.toString();
}

#else

String getKerberosPrincipalFromCache(const String &, const String &, bool)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Kerberos authentication to HDFS is disabled, because ClickHouse was built without SSL");
}

#endif

}

}

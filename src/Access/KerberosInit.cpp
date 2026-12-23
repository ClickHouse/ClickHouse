#include <Access/KerberosInit.h>

#if USE_SSL

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

}

using namespace DB;

namespace
{

/// Whether the cache holds a ticket granting ticket of the principal with more than a fifth of its lifetime left,
/// like the Hadoop Java client, which renews at 80% of the lifetime.
bool hasFreshTicket(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    /// The session key must have a usable encryption type (`default_tgs_encryption_types`, `permitted_encryption_types`).
    if (!Kerberos::isPermittedEncryptionType(ticket_granting_ticket.session_key.type, Kerberos::getUsableSessionKeyTypes(config)))
        return false;

    /// A postdated ticket is invalid until the KDC validates it, so it is not usable yet.
    if (ticket_granting_ticket.ticket_flags & Kerberos::TicketFlag::INVALID)
        return false;

    const Int64 start = ticket_granting_ticket.start_time ? ticket_granting_ticket.start_time : ticket_granting_ticket.auth_time;
    const Int64 end = ticket_granting_ticket.end_time;
    const Int64 lifetime = end - start;
    const Int64 remaining = end - now;
    return start <= now && lifetime > 0 && remaining * 5 > lifetime;
}

/// A renewal keeps the key type, so a ticket whose session key is not permitted any more is not renewed.
bool canBeRenewed(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    return (ticket_granting_ticket.ticket_flags & Kerberos::TicketFlag::RENEWABLE) && ticket_granting_ticket.end_time > now
        && ticket_granting_ticket.renew_till > now
        && Kerberos::isPermittedEncryptionType(ticket_granting_ticket.session_key.type, Kerberos::getUsableSessionKeyTypes(config));
}

/// Other connections that use the cache would authenticate as `principal` after a re-initialization.
[[noreturn]] void throwCacheOfOtherPrincipal(const String & cache, const Kerberos::PrincipalName & owner, const Kerberos::PrincipalName & principal)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR,
        "Principal in credential cache does not match desired name: the cache {} is initialized for {}, and the login of {} "
        "does not replace it, because other connections that use the cache would then authenticate as {}. Give {} its own "
        "cache (for HDFS, set `hadoop_security_kerberos_ticket_cache_path` in the section that sets `hadoop_kerberos_principal`)",
        cache, owner.toString(), principal.toString(), principal.toString(), principal.toString());
}

void kerberosInitImpl(
    const String & keytab_file, const String & principal_name, const String & cache_name, bool force, KerberosInitCacheOfOtherPrincipal other_principal)
{
    auto log = getLogger("KerberosInit");
    if (!std::filesystem::exists(keytab_file))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Keytab file does not exist");

    const auto config = Kerberos::Config::getCurrent();

    /// The name is made by the code (`getKeytabLoginCacheName`), never taken from the configuration.
    const String cache = Kerberos::resolveCredentialCacheName(cache_name, "the credential cache of the keytab login", Kerberos::KeytabLoginCache::ALLOW);

    const Kerberos::PrincipalName principal = Kerberos::parseConfiguredPrincipal(*config, principal_name);
    /// A reload of `default_realm` since the cache was named must not put the tickets into the cache of another principal.
    if (Kerberos::isKeytabLoginCacheName(cache_name) && cache_name != getKeytabLoginCacheName(principal.toString()))
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "The credential cache {} of the keytab login is not the one of {}: `default_realm` was changed since the cache was "
            "named, try again", cache_name, principal.toString());

    const Int64 now = Kerberos::currentTime().seconds;

    std::optional<Kerberos::CredentialCacheContents> contents = Kerberos::loadCredentialCache(cache);
    if (contents && !(contents->default_principal == principal))
    {
        /// Checked again under the lock below; here to fail before the KDC is asked.
        if (other_principal == KerberosInitCacheOfOtherPrincipal::Refuse)
            throwCacheOfOtherPrincipal(cache, contents->default_principal, principal);
        contents.reset();
    }

    const Kerberos::Credential * cached_ticket_granting_ticket = contents
        ? Kerberos::findUsableTicketGrantingTicket(
            *contents, {}, now, config->getClockSkew(), Kerberos::getUsableSessionKeyTypes(*config), config->getPermittedEncryptionTypes())
        : nullptr;
    if (!force && cached_ticket_granting_ticket && hasFreshTicket(*cached_ticket_granting_ticket, *config, now))
        return;

    const Kerberos::KDCClient kdc_client(config);
    std::optional<Kerberos::Credential> ticket_granting_ticket;

    if (cached_ticket_granting_ticket && canBeRenewed(*cached_ticket_granting_ticket, *config, now))
    {
        /// As `kinit` does: if the KDC refuses the renewal, a new ticket is obtained from the keytab.
        try
        {
            ticket_granting_ticket = kdc_client.renewCredential(*cached_ticket_granting_ticket);
        }
        catch (const Exception & e)
        {
            LOG_DEBUG(log, "The KDC refused to renew the ticket of {}, logging in with the keytab: {}", principal.toString(), e.message());
        }
    }

    if (!ticket_granting_ticket)
    {
        const Kerberos::Keytab keytab = Kerberos::Keytab::loadFromFile(keytab_file);
        ticket_granting_ticket = kdc_client.getInitialCredential(keytab, principal);
    }

    /// Storing a new ticket granting ticket initializes the cache (`krb5_cc_initialize` of MIT krb5), which drops the
    /// old service tickets. The cache is read again under its lock to keep what others stored meanwhile. A usable ticket
    /// issued later or in the same second, stored by another process, wins.
    Kerberos::updateCredentialCache(
        cache,
        [&](std::optional<Kerberos::CredentialCacheContents> & current)
        {
            if (current && !(current->default_principal == principal) && other_principal == KerberosInitCacheOfOtherPrincipal::Refuse)
                throwCacheOfOtherPrincipal(cache, current->default_principal, principal);
            if (!current || !(current->default_principal == principal))
            {
                current.emplace();
                current->default_principal = principal;
            }
            /// Only expired tickets of the principal go.
            std::erase_if(current->credentials, [&](const Kerberos::Credential & credential)
            {
                return !credential.is_user_to_user && credential.client == principal && credential.end_time <= now;
            });
            auto issued = [](const Kerberos::Credential & credential) { return credential.start_time ? credential.start_time : credential.auth_time; };
            /// A ticket issued in the same second is kept: a concurrent login stored it, maybe with service tickets that a
            /// new initialization would drop.
            const Kerberos::PrincipalName home_service = Kerberos::PrincipalName::ticketGrantingService(principal.realm, principal.realm);
            const Int64 store_time = Kerberos::currentTime().seconds;
            const bool has_later = std::ranges::any_of(current->credentials, [&](const Kerberos::Credential & credential)
            {
                return !credential.is_user_to_user && credential.client == principal && credential.server == home_service
                    && issued(credential) >= issued(*ticket_granting_ticket)
                    && Kerberos::isCredentialUsable(credential, store_time, config->getClockSkew(), Kerberos::getUsableSessionKeyTypes(*config));
            });
            if (!has_later)
                current->addOrReplace(*ticket_granting_ticket);
            return true;
        });
}

}

void kerberosInit(
    const String & keytab_file, const String & principal, const String & cache_name, bool force, KerberosInitCacheOfOtherPrincipal other_principal)
{
    /// No lock is held across the KDC exchange. Concurrent logins of one principal may both ask the KDC.
    kerberosInitImpl(keytab_file, principal, cache_name, force, other_principal);
}

String resolveKeytabLoginPrincipal(const String & principal)
{
    return Kerberos::parseConfiguredPrincipal(*Kerberos::Config::getCurrent(), principal).toString();
}

String getKeytabLoginCacheName(const String & principal_name)
{
    /// The principal with its realm, in hex: a cache name expands `%{...}`, and two principals must never share a cache.
    const String principal = resolveKeytabLoginPrincipal(principal_name);
    String name(Kerberos::KEYTAB_LOGIN_CACHE_PREFIX);
    const size_t prefix_size = name.size();
    name.resize(prefix_size + principal.size() * 2);
    for (size_t i = 0; i < principal.size(); ++i)
        writeHexByteLowercase(static_cast<UInt8>(principal[i]), name.data() + prefix_size + i * 2);
    return name;
}

#endif // USE_SSL

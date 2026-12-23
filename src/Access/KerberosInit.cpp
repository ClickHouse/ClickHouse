#include <Access/KerberosInit.h>

#if USE_SSL

#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>
#include <mutex>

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

/// Whether the cache holds a ticket-granting ticket of the principal with more than a fifth of its lifetime left.
/// Then there is nothing to renew yet: Hadoop's Java client renews at 80% of the lifetime too. Contacting the KDC
/// on every call instead costs a round trip under the global mutex of `kerberosInit` each time an HDFS client is created.
bool hasFreshTicket(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    /// Only a ticket whose session key has a permitted encryption type counts, so that after a change of the
    /// encryption policy a new ticket is obtained from the keytab.
    const auto permitted = config.getPermittedEncryptionTypes();
    if (std::ranges::find(permitted, ticket_granting_ticket.session_key.type) == permitted.end())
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

/// A ticket whose session key is not permitted any more is not renewed: the renewal would keep its key type.
bool canBeRenewed(const Kerberos::Credential & ticket_granting_ticket, const Kerberos::Config & config, Int64 now)
{
    return (ticket_granting_ticket.ticket_flags & Kerberos::TicketFlag::RENEWABLE) && ticket_granting_ticket.end_time > now
        && ticket_granting_ticket.renew_till > now
        && Kerberos::isPermittedEncryptionType(ticket_granting_ticket.session_key.type, config.getPermittedEncryptionTypes());
}

void kerberosInitImpl(const String & keytab_file, const String & principal_name, const String & cache_name, bool force)
{
    auto log = getLogger("KerberosInit");
    LOG_TRACE(log, "Trying to authenticate with Kerberos v5");

    if (!std::filesystem::exists(keytab_file))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Keytab file does not exist");

    const auto config = Kerberos::Config::load();

    const String cache = Kerberos::resolveCredentialCacheName(cache_name, *config);
    LOG_TRACE(log, "Using cache: {}", cache);

    Kerberos::PrincipalName principal = Kerberos::PrincipalName::parse(principal_name);
    if (principal.realm.empty())
        principal.realm = config->getDefaultRealm();
    LOG_TRACE(log, "Using principal: {}", principal.toString());

    const Int64 now = Kerberos::currentTime().seconds;

    std::optional<Kerberos::CredentialCacheContents> contents = Kerberos::loadCredentialCache(cache);
    if (contents && !(contents->default_principal == principal))
        contents.reset();

    const Kerberos::Credential * cached_ticket_granting_ticket = contents
        ? Kerberos::findUsableTicketGrantingTicket(*contents, {}, now, config->getClockSkew(), config->getPermittedEncryptionTypes())
        : nullptr;
    if (!force && cached_ticket_granting_ticket && hasFreshTicket(*cached_ticket_granting_ticket, *config, now))
    {
        LOG_TRACE(log, "The cache already has a ticket-granting ticket that is not due for renewal");
        return;
    }

    const Kerberos::KDCClient kdc_client(config);
    std::optional<Kerberos::Credential> ticket_granting_ticket;

    if (cached_ticket_granting_ticket && canBeRenewed(*cached_ticket_granting_ticket, *config, now))
    {
        LOG_TRACE(log, "Trying to renew credentials");
        /// As `kinit` does: the KDC may refuse a renewal (for example after a policy change), a new ticket from the keytab is
        /// obtained then. Nothing is changed before the new ticket is there.
        try
        {
            ticket_granting_ticket = kdc_client.renewCredential(*cached_ticket_granting_ticket);
            LOG_TRACE(log, "Successful renewal");
        }
        catch (const Exception & e)
        {
            LOG_DEBUG(log, "Renew failed: {}", e.message());
        }
    }

    if (!ticket_granting_ticket)
    {
        LOG_TRACE(log, "Using keytab: {}", keytab_file);
        const Kerberos::Keytab keytab = Kerberos::Keytab::loadFromFile(keytab_file);
        LOG_TRACE(log, "Trying to get initial credentials");
        ticket_granting_ticket = kdc_client.getInitialCredential(keytab, principal);
        LOG_TRACE(log, "Got initial credentials");
    }

    /// The cache is read again under its lock, so that tickets stored by others since it was read above are kept.
    /// The other tickets of the same principal stay: service tickets remain valid after the renewal of the TGT.
    /// A cache of another principal is replaced, as `kinit` does. A usable TGT issued later, stored meanwhile by another
    /// process, wins; otherwise ours replaces every TGT of the principal, also a postdated one (`kinit -s`).
    Kerberos::updateCredentialCache(
        cache,
        [&](std::optional<Kerberos::CredentialCacheContents> & current)
        {
            if (!current || !(current->default_principal == principal))
            {
                current.emplace();
                current->default_principal = principal;
            }
            current->removeExpired(now);
            auto issued = [](const Kerberos::Credential & credential) { return credential.start_time ? credential.start_time : credential.auth_time; };
            /// Every usable home TGT is compared, not only the selected one: a later one may end sooner.
            const Kerberos::PrincipalName home_service = Kerberos::PrincipalName::ticketGrantingService(principal.realm, principal.realm);
            const Int64 store_time = Kerberos::currentTime().seconds;
            const bool has_later = std::ranges::any_of(current->credentials, [&](const Kerberos::Credential & credential)
            {
                return !credential.is_user_to_user && credential.client == principal && credential.server == home_service
                    && issued(credential) > issued(*ticket_granting_ticket)
                    && Kerberos::isCredentialUsable(credential, store_time, config->getClockSkew(), config->getPermittedEncryptionTypes());
            });
            if (!has_later)
                current->addOrReplace(*ticket_granting_ticket);
            return true;
        });
    LOG_TRACE(log, "Stored credentials");

    LOG_TRACE(log, "Authenticated to Kerberos v5");
}

}

void kerberosInit(const String & keytab_file, const String & principal, const String & cache_name, bool force)
{
    /// One call at a time, so that concurrent calls do not ask the KDC for the same ticket. Lost updates of the cache
    /// are prevented by `updateCredentialCache`.
    static std::mutex kinit_mutex;
    std::lock_guard lock(kinit_mutex);
    kerberosInitImpl(keytab_file, principal, cache_name, force);
}

#endif // USE_SSL

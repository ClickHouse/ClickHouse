#pragma once

#include "config.h"

#if USE_SSL

#include <base/types.h>

#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <memory>
#include <string_view>


namespace DB::Kerberos
{
class GSSKerberosInitiator;
}

namespace DB::HDFS
{

struct Credentials;

/// The client side of the SASL mechanism `GSSAPI` (RFC 4752) as Hadoop RPC uses it: `SaslRpcClient` with the Kerberos
/// `SaslClient` of Java. Only the `auth` quality of protection is supported: after the context is established, the client
/// selects the security layer "none", so the connection is neither signed nor encrypted.
/// The steps: the AP-REQ, then the AP-REP of the server (mutual authentication) answered with an empty token, then the
/// wrapped offer of the security layers answered with the wrapped selection.
class GSSAPIClient
{
public:
    /// `context_` is a new initiator context for the server.
    explicit GSSAPIClient(std::unique_ptr<Kerberos::GSSKerberosInitiator> context_);
    ~GSSAPIClient();

    /// Processes a challenge of the server (empty for the first step) and returns the response.
    String evaluate(std::string_view challenge);

    /// Whether the exchange is finished: the server is authenticated and the security layer is selected.
    [[nodiscard]] bool isComplete() const { return complete; }

    /// Whether the reply of the server was verified: the server accepted the ticket and is authenticated.
    [[nodiscard]] bool isServerAuthenticated() const;

private:
    std::unique_ptr<Kerberos::GSSKerberosInitiator> context;
    bool complete = false;
};

/// The flags that the client requests for the context, the same as Hadoop with `gss_init_sec_context` before.
UInt32 getGSSAPIRequestFlags();

/// An initiator context and what to do once the server accepted its ticket.
struct GSSAPIInitiator
{
    std::unique_ptr<Kerberos::GSSKerberosInitiator> context;
    /// Stores the new ticket that a retry got from the KDC (`Kerberos::storeServiceTicket`). Empty if there is none.
    std::function<void()> store_after_acceptance;
};

/// The context for the server that advertised `protocol/server_id` in its `KERBEROS` authentication method.
/// Throws `ACCESS_DENIED` if it is not the configured `expected_principal` (as `SaslRpcClient.getServerPrincipal` in Hadoop).
/// The service ticket for `expected_principal` comes from the ticket cache of `credentials`, or from the KDC with the
/// ticket granting ticket of the cache. Without a realm, the principal is in `kerberos_settings.default_realm`, or,
/// if there is none, in the realm of the client with referrals (see `Kerberos::getServiceTicketUsingCache` for how a
/// cached ticket then matches). The client is `credentials.kerberos_principal`, else `credentials.user`, else the
/// default principal of the cache. `refused_tickets` are the tickets that servers refused in earlier attempts of the
/// same connection (see `GSSKerberosInitiator::getTicket`): they are not presented again, see
/// `Kerberos::getServiceTicketForRetry`.
GSSAPIInitiator createGSSAPIInitiator(
    const String & protocol,
    const String & server_id,
    const Credentials & credentials,
    const String & expected_principal,
    const VectorWithMemoryTracking<String> & refused_tickets = {});

}

#endif

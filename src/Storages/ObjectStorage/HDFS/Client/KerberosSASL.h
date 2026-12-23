#pragma once

#include "config.h"

#if USE_SSL

#include <base/types.h>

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

/// The context for the server that advertised `protocol/server_id` in its `KERBEROS` authentication method.
/// Throws `ACCESS_DENIED` if it is not the configured `expected_principal` (as `SaslRpcClient.getServerPrincipal` in Hadoop).
/// The service ticket for `expected_principal` comes from the ticket cache of `credentials`, or from the KDC with the
/// ticket granting ticket of the cache. Without a realm, the principal is in the default realm of `krb5.conf`, or,
/// if there is none, in the realm of the client with referrals (see `Kerberos::getServiceTicketUsingCache` for how a
/// cached ticket then matches). `refused_ticket` is the ticket the server refused before (see
/// `GSSKerberosInitiator::getTicket`): it is not used again (`Kerberos::CachedServiceTicket::Replace`).
std::unique_ptr<Kerberos::GSSKerberosInitiator> createGSSAPIInitiator(
    const String & protocol,
    const String & server_id,
    const Credentials & credentials,
    const String & expected_principal,
    const String * refused_ticket = nullptr);

}

#endif
